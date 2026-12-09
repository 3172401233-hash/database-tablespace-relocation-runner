"""Exception types used by the relocation runner."""


class TsrError(Exception):
    """Base class for expected runner failures."""


class CatalogError(TsrError):
    """The catalog is missing, inconsistent, or points at an invalid path."""


class WalCorruptError(TsrError):
    """A WAL frame is truncated beyond the valid tail or fails its checksum."""


class MigrationSafetyError(TsrError):
    """A safety invariant failed before the catalog could be committed."""


class LockTimeoutError(TsrError):
    """The database access barrier was not acquired in time."""


class InjectedFault(TsrError):
    """A fault injected by tests or the acceptance harness."""


class BusinessError(TsrError):
    """A transaction violated a database-level business rule."""


class TablespaceMissingError(CatalogError):
    """The active catalog path or required tablespace files are absent."""
