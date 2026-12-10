using RustyIceberg
using Test

# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------

function _ar_schema()
    Schema([
        Field(Int32(1), "id",    "long";   required=true),
        Field(Int32(2), "value", "double"; required=false),
    ])
end

# ---------------------------------------------------------------------------
# assert_requirements: overriding an auto-derived requirement
# ---------------------------------------------------------------------------

@testset "assert_requirements overrides ref-snapshot-id-match end-to-end" begin
    mktempdir() do warehouse
        cat = catalog_create_memory(warehouse)
        table = C_NULL
        updated1 = C_NULL
        updated2 = C_NULL
        try
            create_namespace(cat, ["ns"])
            table = create_table(cat, ["ns"], "t", _ar_schema())

            files1 = RustyIceberg.with_data_file_writer(table) do w
                write(w, (id=Int64[1], value=[1.0]))
            end
            updated1 = RustyIceberg.with_transaction(table, cat) do tx
                with_overwrite(tx) do action
                    add_data_files(action, files1)
                end
            end
            base_id = table_current_snapshot_id(updated1)

            # A second commit, asserting the *same* base explicitly via assert_requirements
            # (rather than letting the action auto-derive it). Since the table hasn't
            # moved since `updated1` was loaded, this should succeed exactly like a normal
            # commit would.
            files2 = RustyIceberg.with_data_file_writer(updated1; prefix="d2") do w
                write(w, (id=Int64[2], value=[2.0]))
            end
            updated2 = RustyIceberg.with_transaction(updated1, cat) do tx
                with_overwrite(tx) do action
                    add_data_files(action, files2)
                    assert_requirements(action, [AssertRefSnapshotId("main", base_id)])
                end
            end
            @test table_current_snapshot_id(updated2) != base_id
            data = read_table_data(updated2)
            @test sort(data.id) == [1, 2]
        finally
            table    != C_NULL && free_table(table)
            updated1 != C_NULL && free_table(updated1)
            updated2 != C_NULL && free_table(updated2)
            free_catalog!(cat)
        end
    end
    println("✅ assert_requirements overrides ref-snapshot-id-match end-to-end")
end

@testset "assert_requirements override is rejected when it no longer matches the catalog" begin
    mktempdir() do warehouse
        cat = catalog_create_memory(warehouse)
        table = C_NULL
        updated1 = C_NULL
        try
            create_namespace(cat, ["ns"])
            table = create_table(cat, ["ns"], "t", _ar_schema())

            files1 = RustyIceberg.with_data_file_writer(table) do w
                write(w, (id=Int64[1], value=[1.0]))
            end
            updated1 = RustyIceberg.with_transaction(table, cat) do tx
                with_overwrite(tx) do action
                    add_data_files(action, files1)
                end
            end
            base_id = table_current_snapshot_id(updated1)

            # Assert a base snapshot id that is deliberately wrong (doesn't match what the
            # catalog actually has). Since assert_requirements-supplied requirements are not
            # locally pre-validated (that's the whole point -- see the PR this is testing),
            # this must reach the catalog and be rejected there, not fail earlier for the
            # wrong reason.
            files2 = RustyIceberg.with_data_file_writer(updated1; prefix="d2") do w
                write(w, (id=Int64[2], value=[2.0]))
            end
            bogus_base = base_id + 12345
            exc = try
                RustyIceberg.with_transaction(updated1, cat) do tx
                    with_overwrite(tx) do action
                        add_data_files(action, files2)
                        assert_requirements(action, [AssertRefSnapshotId("main", bogus_base)])
                    end
                end
                nothing
            catch e
                e isa RustyIceberg.IcebergException ? e : rethrow()
            end
            @test !isnothing(exc)
            @test exc.code == RustyIceberg.CATALOG_COMMIT_CONFLICT

            # And the catalog must genuinely be untouched by the rejected attempt.
            reloaded = load_table(cat, ["ns"], "t")
            try
                @test table_current_snapshot_id(reloaded) == base_id
            finally
                free_table(reloaded)
            end
        finally
            table    != C_NULL && free_table(table)
            updated1 != C_NULL && free_table(updated1)
            free_catalog!(cat)
        end
    end
    println("✅ assert_requirements override is rejected when it no longer matches the catalog")
end

@testset "assert_requirements adds a new requirement kind alongside derived ones" begin
    mktempdir() do warehouse
        cat = catalog_create_memory(warehouse)
        table = C_NULL
        updated = C_NULL
        try
            create_namespace(cat, ["ns"])
            table = create_table(cat, ["ns"], "t", _ar_schema())

            files = RustyIceberg.with_data_file_writer(table) do w
                write(w, (id=Int64[1], value=[1.0]))
            end

            # CurrentSchemaIdMatch isn't a kind this action derives on its own, so it
            # should ride alongside the auto-derived UuidMatch/RefSnapshotIdMatch, not
            # replace anything -- and since it's correct, the commit still succeeds.
            updated = RustyIceberg.with_transaction(table, cat) do tx
                with_overwrite(tx) do action
                    add_data_files(action, files)
                    assert_requirements(action, [AssertCurrentSchemaId(0)])
                end
            end
            @test !isnothing(table_current_snapshot_id(updated))
        finally
            table   != C_NULL && free_table(table)
            updated != C_NULL && free_table(updated)
            free_catalog!(cat)
        end
    end
    println("✅ assert_requirements adds a new requirement kind alongside derived ones")
end

@testset "assert_requirements: wrong extra requirement kind is rejected by the catalog" begin
    mktempdir() do warehouse
        cat = catalog_create_memory(warehouse)
        table = C_NULL
        try
            create_namespace(cat, ["ns"])
            table = create_table(cat, ["ns"], "t", _ar_schema())

            files = RustyIceberg.with_data_file_writer(table) do w
                write(w, (id=Int64[1], value=[1.0]))
            end

            exc = try
                RustyIceberg.with_transaction(table, cat) do tx
                    with_overwrite(tx) do action
                        add_data_files(action, files)
                        assert_requirements(action, [AssertCurrentSchemaId(999)])
                    end
                end
                nothing
            catch e
                e isa RustyIceberg.IcebergException ? e : rethrow()
            end
            @test !isnothing(exc)
            @test exc.code == RustyIceberg.CATALOG_COMMIT_CONFLICT
        finally
            table != C_NULL && free_table(table)
            free_catalog!(cat)
        end
    end
    println("✅ assert_requirements: wrong extra requirement kind is rejected by the catalog")
end

@testset "assert_requirements accumulates across multiple calls" begin
    mktempdir() do warehouse
        cat = catalog_create_memory(warehouse)
        table = C_NULL
        updated = C_NULL
        try
            create_namespace(cat, ["ns"])
            table = create_table(cat, ["ns"], "t", _ar_schema())
            base_id = table_current_snapshot_id(table)

            files = RustyIceberg.with_data_file_writer(table) do w
                write(w, (id=Int64[1], value=[1.0]))
            end

            # The first call's requirement is deliberately wrong; if a second call to
            # assert_requirements discarded it instead of accumulating onto it, this commit
            # would incorrectly succeed on the strength of the second (correct) requirement
            # alone. `updated` is still assigned (and freed in `finally`) if that happens, so
            # a regression here doesn't also leak a table handle.
            exc = try
                updated = RustyIceberg.with_transaction(table, cat) do tx
                    with_overwrite(tx) do action
                        add_data_files(action, files)
                        assert_requirements(action, [AssertCurrentSchemaId(999)])
                        assert_requirements(action, [AssertLastAssignedFieldId(2)])
                    end
                end
                nothing
            catch e
                e isa RustyIceberg.IcebergException ? e : rethrow()
            end
            @test !isnothing(exc)
            @test exc.code == RustyIceberg.CATALOG_COMMIT_CONFLICT

            # And the catalog must genuinely be untouched by the rejected attempt.
            reloaded = load_table(cat, ["ns"], "t")
            try
                @test table_current_snapshot_id(reloaded) == base_id
            finally
                free_table(reloaded)
            end
        finally
            table   != C_NULL && free_table(table)
            updated != C_NULL && free_table(updated)
            free_catalog!(cat)
        end
    end
    println("✅ assert_requirements accumulates across multiple calls")
end

# ---------------------------------------------------------------------------
# assert_requirements: the remaining requirement kinds, exercised end-to-end
# ---------------------------------------------------------------------------
#
# Each of these sends its requirement through the real JSON -> Rust deserializer and
# catalog check (not just Julia-side construction/equality), so a future rename or type
# change in iceberg-rust's `TableRequirement` enum would be caught here.

@testset "assert_requirements AssertTableUuid matches the real table uuid" begin
    mktempdir() do warehouse
        cat = catalog_create_memory(warehouse)
        table = C_NULL
        updated = C_NULL
        try
            create_namespace(cat, ["ns"])
            table = create_table(cat, ["ns"], "t", _ar_schema())
            uuid = table_uuid(table)

            files = RustyIceberg.with_data_file_writer(table) do w
                write(w, (id=Int64[1], value=[1.0]))
            end

            updated = RustyIceberg.with_transaction(table, cat) do tx
                with_overwrite(tx) do action
                    add_data_files(action, files)
                    assert_requirements(action, [AssertTableUuid(uuid)])
                end
            end
            @test !isnothing(table_current_snapshot_id(updated))
        finally
            table   != C_NULL && free_table(table)
            updated != C_NULL && free_table(updated)
            free_catalog!(cat)
        end
    end
    println("✅ assert_requirements AssertTableUuid matches the real table uuid")
end

@testset "assert_requirements AssertLastAssignedPartitionId matches a fresh unpartitioned table" begin
    mktempdir() do warehouse
        cat = catalog_create_memory(warehouse)
        table = C_NULL
        updated = C_NULL
        try
            create_namespace(cat, ["ns"])
            table = create_table(cat, ["ns"], "t", _ar_schema())

            files = RustyIceberg.with_data_file_writer(table) do w
                write(w, (id=Int64[1], value=[1.0]))
            end

            # A fresh, unpartitioned table's last assigned partition id is 999
            # (iceberg-rust's `UNPARTITIONED_LAST_ASSIGNED_ID`); real partition fields
            # allocated later would start at 1000.
            updated = RustyIceberg.with_transaction(table, cat) do tx
                with_overwrite(tx) do action
                    add_data_files(action, files)
                    assert_requirements(action, [AssertLastAssignedPartitionId(999)])
                end
            end
            @test !isnothing(table_current_snapshot_id(updated))
        finally
            table   != C_NULL && free_table(table)
            updated != C_NULL && free_table(updated)
            free_catalog!(cat)
        end
    end
    println("✅ assert_requirements AssertLastAssignedPartitionId matches a fresh unpartitioned table")
end

@testset "assert_requirements AssertDefaultSpecId matches the unpartitioned default spec" begin
    mktempdir() do warehouse
        cat = catalog_create_memory(warehouse)
        table = C_NULL
        updated = C_NULL
        try
            create_namespace(cat, ["ns"])
            table = create_table(cat, ["ns"], "t", _ar_schema())

            files = RustyIceberg.with_data_file_writer(table) do w
                write(w, (id=Int64[1], value=[1.0]))
            end

            updated = RustyIceberg.with_transaction(table, cat) do tx
                with_overwrite(tx) do action
                    add_data_files(action, files)
                    assert_requirements(action, [AssertDefaultSpecId(0)])
                end
            end
            @test !isnothing(table_current_snapshot_id(updated))
        finally
            table   != C_NULL && free_table(table)
            updated != C_NULL && free_table(updated)
            free_catalog!(cat)
        end
    end
    println("✅ assert_requirements AssertDefaultSpecId matches the unpartitioned default spec")
end

@testset "assert_requirements AssertDefaultSortOrderId matches the unsorted default order" begin
    mktempdir() do warehouse
        cat = catalog_create_memory(warehouse)
        table = C_NULL
        updated = C_NULL
        try
            create_namespace(cat, ["ns"])
            table = create_table(cat, ["ns"], "t", _ar_schema())

            files = RustyIceberg.with_data_file_writer(table) do w
                write(w, (id=Int64[1], value=[1.0]))
            end

            updated = RustyIceberg.with_transaction(table, cat) do tx
                with_overwrite(tx) do action
                    add_data_files(action, files)
                    assert_requirements(action, [AssertDefaultSortOrderId(0)])
                end
            end
            @test !isnothing(table_current_snapshot_id(updated))
        finally
            table   != C_NULL && free_table(table)
            updated != C_NULL && free_table(updated)
            free_catalog!(cat)
        end
    end
    println("✅ assert_requirements AssertDefaultSortOrderId matches the unsorted default order")
end

# ---------------------------------------------------------------------------
# error handling
# ---------------------------------------------------------------------------

@testset "assert_requirements on a freed action throws" begin
    action = RustyIceberg.OverwriteAction()
    free_overwrite_action!(action)
    @test_throws RustyIceberg.IcebergException assert_requirements(action, [AssertTableUuid("00000000-0000-0000-0000-000000000000")])
    println("✅ assert_requirements on a freed action throws")
end

@testset "assert_requirements AssertTableDoesNotExist is rejected against an existing table" begin
    mktempdir() do warehouse
        cat = catalog_create_memory(warehouse)
        table = C_NULL
        try
            create_namespace(cat, ["ns"])
            table = create_table(cat, ["ns"], "t", _ar_schema())

            files = RustyIceberg.with_data_file_writer(table) do w
                write(w, (id=Int64[1], value=[1.0]))
            end

            # AssertTableDoesNotExist only ever succeeds against a nonexistent table (it's
            # meant for create transactions); here it must reach the real catalog check and
            # be rejected, which is the only way to exercise this requirement kind's JSON
            # round-trip against an existing table.
            exc = try
                RustyIceberg.with_transaction(table, cat) do tx
                    with_overwrite(tx) do action
                        add_data_files(action, files)
                        assert_requirements(action, [AssertTableDoesNotExist()])
                    end
                end
                nothing
            catch e
                e isa RustyIceberg.IcebergException ? e : rethrow()
            end
            @test !isnothing(exc)
            @test exc.code == RustyIceberg.CATALOG_COMMIT_CONFLICT
        finally
            table != C_NULL && free_table(table)
            free_catalog!(cat)
        end
    end
    println("✅ assert_requirements AssertTableDoesNotExist is rejected against an existing table")
end

@testset "assert_requirements with an empty vector is a no-op" begin
    mktempdir() do warehouse
        cat = catalog_create_memory(warehouse)
        table = C_NULL
        updated = C_NULL
        try
            create_namespace(cat, ["ns"])
            table = create_table(cat, ["ns"], "t", _ar_schema())

            files = RustyIceberg.with_data_file_writer(table) do w
                write(w, (id=Int64[1], value=[1.0]))
            end

            updated = RustyIceberg.with_transaction(table, cat) do tx
                with_overwrite(tx) do action
                    add_data_files(action, files)
                    assert_requirements(action, TableRequirement[])
                end
            end
            @test !isnothing(table_current_snapshot_id(updated))
        finally
            table   != C_NULL && free_table(table)
            updated != C_NULL && free_table(updated)
            free_catalog!(cat)
        end
    end
    println("✅ assert_requirements with an empty vector is a no-op")
end

# ---------------------------------------------------------------------------
# Pinning the table's identity together with its base snapshot
# ---------------------------------------------------------------------------

@testset "assert_requirements pins the table UUID across a drop and re-create" begin
    # A pinned base of "no snapshot yet" also holds for a table that was dropped and
    # re-created under the same name. Only the UUID tells the two tables apart, and the
    # action's own UUID requirement comes from the table the transaction was built from,
    # i.e. the new one. So a pin is (UUID, snapshot id), not the snapshot id alone.
    mktempdir() do warehouse
        cat = catalog_create_memory(warehouse)
        original = C_NULL
        recreated = C_NULL
        committed = C_NULL
        try
            create_namespace(cat, ["ns"])
            original = create_table(cat, ["ns"], "t", _ar_schema())
            pinned_uuid = table_uuid(original)
            @test table_current_snapshot_id(original) === nothing

            drop_table(cat, ["ns"], "t")
            recreated = create_table(cat, ["ns"], "t", _ar_schema())
            @test table_uuid(recreated) != pinned_uuid

            commit_with(pin) = RustyIceberg.with_transaction(recreated, cat) do tx
                files = RustyIceberg.with_data_file_writer(recreated) do w
                    write(w, (id=Int64[1], value=[1.0]))
                end
                with_overwrite(tx) do action
                    add_data_files(action, files)
                    assert_requirements(action, pin)
                end
            end

            exc = try
                commit_with([AssertTableUuid(pinned_uuid), AssertRefSnapshotId("main", nothing)])
                nothing
            catch e
                e isa RustyIceberg.IcebergException ? e : rethrow()
            end
            @test !isnothing(exc)
            @test exc.code == RustyIceberg.CATALOG_COMMIT_CONFLICT
            reloaded = load_table(cat, ["ns"], "t")
            try
                @test table_current_snapshot_id(reloaded) === nothing
            finally
                free_table(reloaded)
            end

            # Without the UUID, the pin holds for the re-created table and the commit lands.
            committed = commit_with([AssertRefSnapshotId("main", nothing)])
            @test table_current_snapshot_id(committed) !== nothing
        finally
            original  != C_NULL && free_table(original)
            recreated != C_NULL && free_table(recreated)
            committed != C_NULL && free_table(committed)
            free_catalog!(cat)
        end
    end
    println("✅ assert_requirements pins the table UUID across a drop and re-create")
end

@testset "TableRequirement equality and hashing agree" begin
    a = AssertRefSnapshotId("main", 7)
    b = AssertRefSnapshotId("main", 7)
    @test a == b
    @test hash(a) == hash(b)
    @test length(Set([a, b, AssertRefSnapshotId("main", nothing)])) == 2
    @test hash(AssertTableUuid("u")) != hash(AssertRefSnapshotId("u", nothing))
end

@testset "assert_requirements pins commits through the REST catalog" begin
    # The tests above use the in-memory catalog, which checks requirements in-process.
    # Production commits go through a REST catalog: requirements travel as JSON, the
    # catalog enforces them, a failed one comes back as 409, and iceberg-rust's commit
    # loop reloads the table, rebases and retries on 409 before giving up. A pin must
    # survive all of that.
    catalog = RustyIceberg.catalog_create_rest(get_catalog_uri(); properties=get_catalog_properties())
    ns = ["test_assert_req_$(round(Int, time() * 1000))"]
    name = "pinned"
    table = C_NULL
    first = C_NULL
    second = C_NULL
    try
        create_namespace(catalog, ns)
        table = create_table(catalog, ns, name, _ar_schema())
        uuid = table_uuid(table)
        @test table_current_snapshot_id(table) === nothing

        commit_from(base, pin, id) = RustyIceberg.with_transaction(base, catalog) do tx
            files = RustyIceberg.with_data_file_writer(base; prefix="d$id") do w
                write(w, (id=Int64[id], value=[Float64(id)]))
            end
            with_overwrite(tx) do action
                add_data_files(action, files)
                assert_requirements(action, [AssertTableUuid(uuid), AssertRefSnapshotId("main", pin)])
            end
        end

        # A commit pinned to the state it was built from lands.
        first = commit_from(table, nothing, 1)
        first_id = table_current_snapshot_id(first)
        @test first_id !== nothing

        # Re-running that commit from the same stale handle, as a retry after a commit
        # whose outcome was unknown would, must not land a second time. Unpinned, the
        # commit loop would rebase it onto the new snapshot and succeed.
        exc = try
            commit_from(table, nothing, 2)
            nothing
        catch e
            e isa RustyIceberg.IcebergException ? e : rethrow()
        end
        @test !isnothing(exc)
        @test exc.code == RustyIceberg.CATALOG_COMMIT_CONFLICT
        reloaded = load_table(catalog, ns, name)
        try
            @test table_current_snapshot_id(reloaded) == first_id
        finally
            free_table(reloaded)
        end

        # A commit pinned to the current snapshot lands.
        second = commit_from(first, first_id, 3)
        @test table_current_snapshot_id(second) != first_id
    finally
        table != C_NULL && free_table(table)
        first != C_NULL && free_table(first)
        second != C_NULL && free_table(second)
        try
            drop_table(catalog, ns, name)
        catch
        end
        try
            drop_namespace(catalog, ns)
        catch
        end
        free_catalog!(catalog)
    end
    println("✅ assert_requirements pins commits through the REST catalog")
end

@testset "table_current_schema_id and AssertCurrentSchemaId" begin
    mktempdir() do warehouse
        cat = catalog_create_memory(warehouse)
        table = C_NULL
        try
            create_namespace(cat, ["ns"])
            table = create_table(cat, ["ns"], "t", _ar_schema())
            schema_id = table_current_schema_id(table)
            @test schema_id === Int32(0)

            commit_asserting(id) = RustyIceberg.with_transaction(table, cat) do tx
                with_overwrite(tx) do action
                    files = RustyIceberg.with_data_file_writer(table; prefix="s$(id)") do w
                        write(w, (id=Int64[1], value=[1.0]))
                    end
                    add_data_files(action, files)
                    assert_requirements(action, [AssertCurrentSchemaId(id)])
                end
            end

            # A schema the table isn't at fails the commit as a conflict.
            err = @test_throws IcebergException commit_asserting(schema_id + 1)
            @test err.value.code == RustyIceberg.CATALOG_COMMIT_CONFLICT

            # The schema it is at lets the commit through.
            updated = commit_asserting(schema_id)
            @test !isnothing(table_current_snapshot_id(updated))
            @test table_current_schema_id(updated) == schema_id
            free_table(updated)
        finally
            table != C_NULL && free_table(table)
            free_catalog!(cat)
        end
    end
end
