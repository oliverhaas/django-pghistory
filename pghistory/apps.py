import django.apps
from django.db import connections
from django.db.backends.signals import connection_created
from django.db.models.signals import class_prepared, post_migrate

from pghistory import config
from pghistory.runtime import _inject_history_context


def _install_wrapper(connection, **kwargs):
    # The injected SQL is Postgres-only. Insert first so this wrapper sees the
    # original statement before others (e.g. pgtrigger.ignore) prepend a SELECT
    if (
        connection.vendor == "postgresql"
        and _inject_history_context not in connection.execute_wrappers
    ):
        connection.execute_wrappers.insert(0, _inject_history_context)


def pgh_setup(sender, **kwargs):
    if hasattr(sender, "pghistory_setup"):
        sender.pghistory_setup()


def install_on_migrate(using, **kwargs):  # pragma: no cover
    if config.install_context_func_on_migrate():
        Context = django.apps.apps.get_model("pghistory", "Context")
        Context.install_pgh_attach_context_func(using=using)


class PGHistoryConfig(django.apps.AppConfig):
    name = "pghistory"

    def __init__(self, *args, **kwargs):
        """
        Install pgtriggers for Change detection models whenever
        the change detection model class is ready. We have to do this
        in __init__ instead of ready() here since the class_prepared
        signal is emitted before models are ready
        """
        class_prepared.connect(pgh_setup)
        super().__init__(*args, **kwargs)

    def ready(self):
        # Register custom checks
        from pghistory import checks  # noqa

        post_migrate.connect(install_on_migrate, sender=self)

        connection_created.connect(_install_wrapper)
        for alias in connections:
            _install_wrapper(connections[alias])
