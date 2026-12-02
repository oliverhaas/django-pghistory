import asyncio
from concurrent.futures import ThreadPoolExecutor

import ddf
import pgtrigger
import pytest
from asgiref.sync import sync_to_async
from django.db import connection
from django.db.utils import ConnectionHandler

import pghistory.models
import pghistory.tests.models as test_models
from pghistory import utils

if utils.psycopg_maj_version == 2:
    from psycopg2 import sql as psycopg_sql
else:
    from psycopg import sql as psycopg_sql


@pytest.mark.asyncio
@pytest.mark.django_db
async def test_async_context():
    async with pghistory.context(example="context"):
        dummy = await test_models.BigAutoFieldModel.objects.acreate()

    event = await test_models.BigAutoFieldModel.pgh_event_model.objects.select_related(
        "pgh_context"
    ).aget()
    assert event.pgh_obj_id == dummy.id
    assert event.pgh_context is not None
    assert event.pgh_context.metadata == {"example": "context"}

    # async pytest django does not clean up the database. Clean up manually
    await test_models.BigAutoFieldModel.pgh_event_model.objects.all().adelete()
    await test_models.BigAutoFieldModel.objects.all().adelete()
    await pghistory.models.Context.objects.all().adelete()


@pytest.mark.django_db(transaction=True)
def test_concurrent_index_creation():
    """
    Verify that context tracking works even when creating
    concurrent indices. This operation is not compatible with
    context tracking and should be ignored
    """
    with pghistory.context(key1="val1"):
        with connection.cursor() as cursor:
            cursor.execute(
                f"""
                CREATE INDEX   CONCURRENTLY IF NOT EXISTS idx_name ON
                {test_models.SnapshotModel._meta.db_table}
                (dt_field)
            """
            )


@pytest.mark.django_db
def test_named_cursor():
    """
    Verify that context tracking still works when a named
    cursor is used. Named cursors are used in Django when using
    .iterator()
    """
    with pghistory.context(key1="val1") as ctx:
        # Creating the EventModel will trigger an event, which will
        # attach the current context
        ddf.G("tests.EventModel")

        ctx1 = pghistory.models.Context.objects.get()
        assert ctx1.id == ctx.id
        assert ctx1.metadata == {"key1": "val1"}

        for val in test_models.EventModel.objects.iterator():
            assert val


@pytest.mark.django_db()
@pytest.mark.parametrize("event_model", [test_models.EventModel, test_models.EventModelStatement])
def test_scope_inside_transaction(event_model):
    """
    Tests some characteristics of context scope when in a transaction
    """
    # No context should be attached at first
    no_ctx = ddf.G(event_model)
    assert no_ctx.events.get().pgh_context_id is None

    # Attach context
    with pghistory.context() as ctx:
        with_ctx = ddf.G(event_model)
        assert with_ctx.events.get().pgh_context_id == ctx.id

    # Although we are out of the context manager, we are still in
    # a transaction, so local context variables will still persist
    with_local_ctx = ddf.G(event_model)
    assert with_local_ctx.events.get().pgh_context_id == ctx.id


@pytest.mark.django_db
@pytest.mark.parametrize("event_model", [test_models.EventModel, test_models.EventModelStatement])
def test_track_context_id(mocker, event_model):
    """
    Verifies the tracker attaches a context uuid
    """
    with pghistory.context() as ctx:
        m = ddf.G(event_model)
        orig_dt = m.dt_field
        orig_int = m.int_field

        assert list(m.events.values()) == [
            {
                "pgh_created_at": mocker.ANY,
                "pgh_context_id": ctx.id,
                "dt_field": orig_dt,
                "pgh_id": mocker.ANY,
                "pgh_label": "model.create",
                "int_field": orig_int,
                "pgh_obj_id": m.id,
                "id": m.id,
            }
        ]


@pytest.mark.django_db
def test_track_context_metadata_single_quote(mocker):
    """
    Verifies that context metadata with single quotes is properly
    escaped
    """
    with pghistory.context(
        key1="can't",
        key2="''quoted''",
    ) as ctx:
        # Creating the EventModel will trigger an event, which will
        # attach the current context
        ddf.G("tests.EventModel")

    ctx1 = pghistory.models.Context.objects.get()
    assert ctx1.id == ctx.id
    assert ctx1.metadata == {
        "key1": "can't",
        "key2": "''quoted''",
    }


@pytest.mark.django_db
def test_track_context_metadata_percent(mocker):
    """
    Verifies that context metadata with single quotes is properly
    escaped
    """
    with pghistory.context(key="%s") as ctx:
        # Creating the EventModel will trigger an event, which will
        # attach the current context
        ddf.G("tests.EventModel")

    ctx1 = pghistory.models.Context.objects.get()
    assert ctx1.id == ctx.id
    assert ctx1.metadata == {"key": "%s"}


@pytest.mark.django_db
@pytest.mark.parametrize("event_model", [test_models.EventModel, test_models.EventModelStatement])
def test_track_context_metadata(mocker, event_model):
    """
    Verifies that the proper metadata is attached to a tracked event
    """
    with pghistory.context(key1="val1") as ctx:
        # Creating the EventModel will trigger an event, which will
        # attach the current context
        m1 = ddf.G(event_model, int_field=1)

        ctx1 = pghistory.models.Context.objects.get()
        assert ctx1.id == ctx.id
        assert ctx1.metadata == {"key1": "val1"}

        # Attach additional metadata
        with pghistory.context(key2="val2"):
            # Perform another event so that context will be flushed
            m1.int_field = 2
            m1.save()

            ctx1.refresh_from_db()
            assert ctx1.id == ctx.id
            assert ctx1.metadata == {"key1": "val1", "key2": "val2"}

        # Even after exiting inner context, the metadata persists until
        # the end of the outer context
        m1.int_field = 3
        m1.save()
        ctx1.refresh_from_db()
        assert ctx1.id == ctx.id
        assert ctx1.metadata == {"key1": "val1", "key2": "val2"}

    # Starting a new tracking session will result in a new context object
    with pghistory.context() as ctx:
        ddf.G(event_model)
        assert pghistory.models.Context.objects.count() == 2
        ctx2 = pghistory.models.Context.objects.exclude(id=ctx1.id).get()
        assert ctx2.id == ctx.id
        assert ctx2.metadata == {}


@pytest.mark.django_db
@pytest.mark.parametrize("event_model", [test_models.EventModel, test_models.EventModelStatement])
def test_nested_tracking(mocker, event_model):
    """
    Verifies the tracker can be nested many times without issue
    """
    with pghistory.context() as ctx:
        with pghistory.context() as nested_ctx:
            assert ctx.id == nested_ctx.id
            m = ddf.G(event_model, int_field=2)

            assert list(m.events.values()) == [
                {
                    "pgh_created_at": mocker.ANY,
                    "pgh_context_id": ctx.id,
                    "dt_field": m.dt_field,
                    "pgh_id": mocker.ANY,
                    "pgh_label": "model.create",
                    "int_field": m.int_field,
                    "pgh_obj_id": m.id,
                    "id": m.id,
                }
            ]

        m.int_field = 3
        m.save()

        assert list(m.events.values().order_by("pgh_id")) == [
            {
                "pgh_created_at": mocker.ANY,
                "pgh_context_id": ctx.id,
                "dt_field": m.dt_field,
                "pgh_id": mocker.ANY,
                "pgh_label": "model.create",
                "int_field": 2,
                "pgh_obj_id": m.id,
                "id": m.id,
            },
            {
                "pgh_created_at": mocker.ANY,
                "pgh_context_id": ctx.id,
                "dt_field": m.dt_field,
                "pgh_id": mocker.ANY,
                "pgh_label": "before_update",
                "int_field": 2,
                "pgh_obj_id": m.id,
                "id": m.id,
            },
        ]


@pytest.mark.asyncio
@pytest.mark.django_db(transaction=True)
async def test_concurrent_async_contexts():
    """Two concurrent async tasks each opening their own pghistory.context
    must produce two independent Contexts with disjoint metadata.
    """

    async def handler(label):
        async with pghistory.context(label=label):
            await test_models.BigAutoFieldModel.objects.acreate()

    await asyncio.gather(handler("a"), handler("b"))

    contexts = [
        c async for c in pghistory.models.Context.objects.order_by("metadata__label").all()
    ]
    assert [c.metadata for c in contexts] == [{"label": "a"}, {"label": "b"}]

    await test_models.BigAutoFieldModel.pgh_event_model.objects.all().adelete()
    await test_models.BigAutoFieldModel.objects.all().adelete()
    await pghistory.models.Context.objects.all().adelete()


@pytest.mark.asyncio
@pytest.mark.django_db(transaction=True)
async def test_thread_sensitive_false_propagates_context():
    """sync_to_async(thread_sensitive=False) must still inject pgh context.

    A user-supplied sync callable dispatched to a non-shared worker thread
    runs against a different connection than the async caller's, so the
    execute_wrapper must be present there too.
    """

    def create():
        return test_models.BigAutoFieldModel.objects.create()

    async with pghistory.context(label="non_sensitive"):
        await sync_to_async(create, thread_sensitive=False)()

    obj = await test_models.BigAutoFieldModel.objects.aget()
    event = await test_models.BigAutoFieldModel.pgh_event_model.objects.select_related(
        "pgh_context"
    ).aget(pgh_obj_id=obj.id)
    assert event.pgh_context is not None
    assert event.pgh_context.metadata == {"label": "non_sensitive"}

    await test_models.BigAutoFieldModel.pgh_event_model.objects.all().adelete()
    await test_models.BigAutoFieldModel.objects.all().adelete()
    await pghistory.models.Context.objects.all().adelete()


@pytest.mark.asyncio
@pytest.mark.django_db(transaction=True)
async def test_asyncio_to_thread_propagates_context():
    """asyncio.to_thread must still inject pgh context.

    Same root cause as thread_sensitive=False: the worker runs on a fresh
    thread with its own DB connection.
    """

    def create():
        return test_models.BigAutoFieldModel.objects.create()

    async with pghistory.context(label="to_thread"):
        await asyncio.to_thread(create)

    obj = await test_models.BigAutoFieldModel.objects.aget()
    event = await test_models.BigAutoFieldModel.pgh_event_model.objects.select_related(
        "pgh_context"
    ).aget(pgh_obj_id=obj.id)
    assert event.pgh_context is not None
    assert event.pgh_context.metadata == {"label": "to_thread"}

    await test_models.BigAutoFieldModel.pgh_event_model.objects.all().adelete()
    await test_models.BigAutoFieldModel.objects.all().adelete()
    await pghistory.models.Context.objects.all().adelete()


@pytest.mark.asyncio
@pytest.mark.django_db(transaction=True)
async def test_cancellation_does_not_leak_context():
    """A task cancelled inside pghistory.context must not leak its context
    state to subsequent tasks running on the same executor thread.
    """
    cancel_started = asyncio.Event()

    async def cancelled_handler():
        async with pghistory.context(label="leaky"):
            cancel_started.set()
            await asyncio.sleep(10)

    task = asyncio.create_task(cancelled_handler())
    await cancel_started.wait()
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass

    async def no_context_handler():
        await test_models.BigAutoFieldModel.objects.acreate()

    await no_context_handler()

    obj = await test_models.BigAutoFieldModel.objects.aget()
    event = await test_models.BigAutoFieldModel.pgh_event_model.objects.aget(pgh_obj_id=obj.id)
    assert event.pgh_context_id is None

    await test_models.BigAutoFieldModel.pgh_event_model.objects.all().adelete()
    await test_models.BigAutoFieldModel.objects.all().adelete()
    await pghistory.models.Context.objects.all().adelete()


@pytest.mark.django_db
@pytest.mark.parametrize(
    "sql",
    [
        pytest.param("SELECT 1; SELECT 2", id="multi_statement"),
        pytest.param(psycopg_sql.SQL("SELECT {}").format(psycopg_sql.Literal(1)), id="composed"),
    ],
)
def test_queries_outside_context_are_untouched(sql):
    """The execute wrapper is installed on every connection, so outside of
    pghistory.context a query must behave as it does on the raw driver.
    """
    connection.ensure_connection()
    with connection.connection.cursor() as raw_cursor:
        raw_cursor.execute(sql)
        expected = raw_cursor.fetchone()

    with connection.cursor() as cursor:
        cursor.execute(sql)
        assert cursor.fetchone() == expected


@pytest.mark.django_db
def test_context_ignores_non_postgres_connections():
    """Writes to a non-Postgres database inside pghistory.context must work.
    The context SQL is Postgres-only and must not reach other vendors.
    """
    sqlite = ConnectionHandler(
        {"default": {"ENGINE": "django.db.backends.sqlite3", "NAME": ":memory:"}}
    )["default"]
    try:
        with sqlite.cursor() as cursor:
            cursor.execute("CREATE TABLE item (value int)")
            with pghistory.context(label="sqlite"):
                cursor.execute("INSERT INTO item VALUES (1)")
            cursor.execute("SELECT value FROM item")
            assert cursor.fetchone() == (1,)
    finally:
        sqlite.close()


@pytest.mark.django_db(transaction=True)
def test_context_tracked_when_pgtrigger_wrapper_installed_first():
    """In a fresh thread pgtrigger.ignore registers its wrapper before the connection
    opens. pghistory must still see the statement, not pgtrigger's prepended SELECT.
    """

    def create():
        try:
            with pgtrigger.ignore("tests.BigAutoFieldModel:update_update"):
                with pghistory.context(label="ignore"):
                    return test_models.BigAutoFieldModel.objects.create()
        finally:
            connection.close()

    with ThreadPoolExecutor(max_workers=1) as executor:
        obj = executor.submit(create).result()

    event = test_models.BigAutoFieldModel.pgh_event_model.objects.select_related(
        "pgh_context"
    ).get(pgh_obj_id=obj.id)
    assert event.pgh_context is not None
    assert event.pgh_context.metadata == {"label": "ignore"}
