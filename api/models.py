from __future__ import annotations

import uuid
from datetime import date, datetime

from sqlalchemy import (
    BIGINT,
    Boolean,
    Date,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from api.db import Base


class User(Base):
    __tablename__ = "users"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_key: Mapped[str] = mapped_column(String, nullable=False, unique=True)
    display_name: Mapped[str] = mapped_column(String, nullable=False)
    email: Mapped[str | None] = mapped_column(String)
    role: Mapped[str] = mapped_column(String, nullable=False, default="user")
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    admin_portal_access: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    lab_status: Mapped[str] = mapped_column(String, nullable=False, default="yes")
    default_path: Mapped[str | None] = mapped_column(Text)
    password_hash: Mapped[str | None] = mapped_column(Text)
    metadata_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    owned_projects: Mapped[list["Project"]] = relationship(back_populates="owner")
    owned_experiment_projects: Mapped[list["ExperimentProject"]] = relationship(back_populates="owner")
    owned_raw_datasets: Mapped[list["RawDataset"]] = relationship(back_populates="owner")
    owned_misc_storage_items: Mapped[list["MiscStorageItem"]] = relationship(back_populates="owner")
    project_acl_entries: Mapped[list["ProjectAcl"]] = relationship(back_populates="user")
    project_groups: Mapped[list["ProjectGroup"]] = relationship(back_populates="owner")
    project_notes: Mapped[list["ProjectNote"]] = relationship(back_populates="author")
    project_locks: Mapped[list["ProjectLock"]] = relationship(back_populates="owner")
    requested_indexing_jobs: Mapped[list["IndexingJob"]] = relationship(
        back_populates="requested_by", foreign_keys="IndexingJob.requested_by_user_id"
    )
    owned_indexing_jobs: Mapped[list["IndexingJob"]] = relationship(
        back_populates="owner", foreign_keys="IndexingJob.owner_user_id"
    )
    storage_migration_batches: Mapped[list["StorageMigrationBatch"]] = relationship(back_populates="owner")
    storage_accounts: Mapped[list["UserStorageAccount"]] = relationship(back_populates="user")
    sessions: Mapped[list["UserSession"]] = relationship(back_populates="user")
    requested_lifecycle_events: Mapped[list["StorageLifecycleEvent"]] = relationship(back_populates="requested_by")
    archive_policy_runs: Mapped[list["ArchivePolicyRun"]] = relationship(back_populates="triggered_by")
    micromanager_ingest_runs: Mapped[list["MicroManagerIngestRun"]] = relationship(back_populates="triggered_by")
    acquisition_sessions: Mapped[list["AcquisitionSession"]] = relationship(back_populates="owner")
    external_user_records: Mapped[list["ExternalUserRecord"]] = relationship(back_populates="matched_user")
    external_credentials: Mapped[list["ExternalUserCredential"]] = relationship(back_populates="user")
    reviewed_external_match_candidates: Mapped[list["ExternalMatchCandidate"]] = relationship(
        back_populates="reviewed_by"
    )


    @property
    def initial_password_change_required(self) -> bool:
        return (self.metadata_json or {}).get("initial_password_change_required") is True

class StorageRoot(Base):
    __tablename__ = "storage_roots"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String, nullable=False, unique=True)
    root_type: Mapped[str] = mapped_column(String, nullable=False)
    host_scope: Mapped[str] = mapped_column(String, nullable=False)
    path_prefix: Mapped[str] = mapped_column(String, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    project_locations: Mapped[list["ProjectLocation"]] = relationship(back_populates="storage_root")
    raw_dataset_locations: Mapped[list["RawDatasetLocation"]] = relationship(back_populates="storage_root")
    misc_storage_items: Mapped[list["MiscStorageItem"]] = relationship(back_populates="storage_root")
    acquisition_sessions: Mapped[list["AcquisitionSession"]] = relationship(back_populates="landing_storage_root")
    user_storage_accounts: Mapped[list["UserStorageAccount"]] = relationship(back_populates="home_storage_root")


class StorageProvider(Base):
    __tablename__ = "storage_providers"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    provider_key: Mapped[str] = mapped_column(String, nullable=False, unique=True)
    display_name: Mapped[str] = mapped_column(String, nullable=False)
    provider_kind: Mapped[str] = mapped_column(String, nullable=False, default="posix_mount")
    mount_root: Mapped[str | None] = mapped_column(Text)
    quota_mode: Mapped[str] = mapped_column(String, nullable=False, default="measured_only")
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    capabilities_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    config_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    user_accounts: Mapped[list["UserStorageAccount"]] = relationship(back_populates="provider")
    quota_snapshots: Mapped[list["StorageQuotaSnapshot"]] = relationship(back_populates="provider")
    provisioning_events: Mapped[list["StorageProvisioningEvent"]] = relationship(back_populates="provider")


class UserStorageAccount(Base):
    __tablename__ = "user_storage_accounts"
    __table_args__ = (
        UniqueConstraint("user_id", "provider_id", name="uq_user_storage_accounts_user_provider"),
        UniqueConstraint("provider_id", "provider_user_key", name="uq_user_storage_accounts_provider_user"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="CASCADE"), nullable=False
    )
    provider_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("storage_providers.id", ondelete="CASCADE"), nullable=False
    )
    provider_user_key: Mapped[str] = mapped_column(String, nullable=False)
    home_storage_root_id: Mapped[int | None] = mapped_column(ForeignKey("storage_roots.id", ondelete="SET NULL"))
    home_relative_path: Mapped[str | None] = mapped_column(Text)
    quota_bytes: Mapped[int | None] = mapped_column(BIGINT)
    quota_status: Mapped[str] = mapped_column(String, nullable=False, default="unknown")
    provisioning_status: Mapped[str] = mapped_column(String, nullable=False, default="planned")
    last_synced_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    metadata_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    user: Mapped[User] = relationship(back_populates="storage_accounts")
    provider: Mapped[StorageProvider] = relationship(back_populates="user_accounts")
    home_storage_root: Mapped[StorageRoot | None] = relationship(back_populates="user_storage_accounts")
    quota_snapshots: Mapped[list["StorageQuotaSnapshot"]] = relationship(back_populates="storage_account")
    provisioning_events: Mapped[list["StorageProvisioningEvent"]] = relationship(back_populates="storage_account")


class StorageQuotaSnapshot(Base):
    __tablename__ = "storage_quota_snapshots"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="CASCADE"), nullable=False
    )
    provider_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("storage_providers.id", ondelete="CASCADE"), nullable=False
    )
    storage_account_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("user_storage_accounts.id", ondelete="SET NULL")
    )
    provider_user_key: Mapped[str] = mapped_column(String, nullable=False)
    quota_bytes: Mapped[int | None] = mapped_column(BIGINT)
    provider_used_bytes: Mapped[int | None] = mapped_column(BIGINT)
    hub_project_bytes: Mapped[int] = mapped_column(BIGINT, nullable=False, default=0)
    hub_raw_bytes: Mapped[int] = mapped_column(BIGINT, nullable=False, default=0)
    hub_artifact_bytes: Mapped[int] = mapped_column(BIGINT, nullable=False, default=0)
    measured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    metadata_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)

    user: Mapped[User] = relationship()
    provider: Mapped[StorageProvider] = relationship(back_populates="quota_snapshots")
    storage_account: Mapped[UserStorageAccount | None] = relationship(back_populates="quota_snapshots")


class StorageProvisioningEvent(Base):
    __tablename__ = "storage_provisioning_events"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL")
    )
    provider_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("storage_providers.id", ondelete="SET NULL")
    )
    storage_account_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("user_storage_accounts.id", ondelete="SET NULL")
    )
    event_kind: Mapped[str] = mapped_column(String, nullable=False)
    status: Mapped[str] = mapped_column(String, nullable=False, default="recorded")
    message: Mapped[str | None] = mapped_column(Text)
    metadata_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    user: Mapped[User | None] = relationship()
    provider: Mapped[StorageProvider | None] = relationship(back_populates="provisioning_events")
    storage_account: Mapped[UserStorageAccount | None] = relationship(back_populates="provisioning_events")


class UserSession(Base):
    __tablename__ = "user_sessions"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="CASCADE"), nullable=False
    )
    token_hash: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    status: Mapped[str] = mapped_column(String, nullable=False, default="active")
    client_label: Mapped[str | None] = mapped_column(String)
    last_seen_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    user: Mapped[User] = relationship(back_populates="sessions")


class SystemSetting(Base):
    __tablename__ = "system_settings"

    key: Mapped[str] = mapped_column(String, primary_key=True)
    value_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )


class RawDataset(Base):
    __tablename__ = "raw_datasets"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    owner_user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL")
    )
    external_key: Mapped[str | None] = mapped_column(String, unique=True)
    microscope_name: Mapped[str | None] = mapped_column(String)
    acquisition_label: Mapped[str] = mapped_column(String, nullable=False)
    data_format: Mapped[str] = mapped_column(String, nullable=False, default="unknown")
    visibility: Mapped[str] = mapped_column(String, nullable=False, default="private")
    status: Mapped[str] = mapped_column(String, nullable=False, default="discovered")
    completeness_status: Mapped[str] = mapped_column(String, nullable=False, default="unknown")
    lifecycle_tier: Mapped[str] = mapped_column(String, nullable=False, default="hot")
    archive_status: Mapped[str] = mapped_column(String, nullable=False, default="none")
    archive_uri: Mapped[str | None] = mapped_column(Text)
    archive_compression: Mapped[str | None] = mapped_column(String)
    display_settings_uri: Mapped[str | None] = mapped_column(Text)
    notes: Mapped[str | None] = mapped_column(Text)
    reclaimable_bytes: Mapped[int] = mapped_column(BIGINT, nullable=False, default=0)
    last_accessed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    total_bytes: Mapped[int] = mapped_column(BIGINT, nullable=False, default=0)
    last_size_scan_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    ended_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    metadata_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    backup_status: Mapped[str] = mapped_column(String, nullable=False, default="none")
    backup_excluded: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    last_backup_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    backup_snapshot_id: Mapped[str | None] = mapped_column(Text)
    storage_optimization_status: Mapped[str] = mapped_column(String, nullable=False, default="none")
    storage_optimization_run_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))
    storage_optimization_saved_bytes: Mapped[int] = mapped_column(BIGINT, nullable=False, default=0)
    storage_optimized_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    owner: Mapped[User | None] = relationship(back_populates="owned_raw_datasets")
    locations: Mapped[list["RawDatasetLocation"]] = relationship(back_populates="raw_dataset")
    positions: Mapped[list["RawDatasetPosition"]] = relationship(back_populates="raw_dataset")
    project_links: Mapped[list["ProjectRawLink"]] = relationship(back_populates="raw_dataset")
    experiment_links: Mapped[list["ExperimentRawLink"]] = relationship(back_populates="raw_dataset")
    lifecycle_events: Mapped[list["StorageLifecycleEvent"]] = relationship(back_populates="raw_dataset")
    external_match_candidates: Mapped[list["ExternalMatchCandidate"]] = relationship(back_populates="raw_dataset")


class RawDatasetLocation(Base):
    __tablename__ = "raw_dataset_locations"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    raw_dataset_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("raw_datasets.id", ondelete="CASCADE"), nullable=False
    )
    storage_root_id: Mapped[int] = mapped_column(
        ForeignKey("storage_roots.id", ondelete="RESTRICT"), nullable=False
    )
    relative_path: Mapped[str] = mapped_column(String, nullable=False)
    is_preferred: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    access_mode: Mapped[str] = mapped_column(String, nullable=False, default="read")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    raw_dataset: Mapped[RawDataset] = relationship(back_populates="locations")
    storage_root: Mapped[StorageRoot] = relationship(back_populates="raw_dataset_locations")


class MiscStorageItem(Base):
    __tablename__ = "misc_storage_items"
    __table_args__ = (
        UniqueConstraint("storage_root_id", "relative_path", name="uq_misc_storage_items_root_path"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    parent_item_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("misc_storage_items.id", ondelete="SET NULL")
    )
    owner_user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL")
    )
    storage_root_id: Mapped[int] = mapped_column(
        ForeignKey("storage_roots.id", ondelete="RESTRICT"), nullable=False
    )
    relative_path: Mapped[str] = mapped_column(Text, nullable=False)
    display_name: Mapped[str] = mapped_column(Text, nullable=False)
    item_kind: Mapped[str] = mapped_column(String, nullable=False, default="directory")
    category: Mapped[str] = mapped_column(String, nullable=False, default="unknown")
    status: Mapped[str] = mapped_column(String, nullable=False, default="indexed")
    visibility: Mapped[str] = mapped_column(String, nullable=False, default="private")
    scan_depth: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    scan_status: Mapped[str] = mapped_column(String, nullable=False, default="measured")
    total_bytes: Mapped[int] = mapped_column(BIGINT, nullable=False, default=0)
    child_dir_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    child_file_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    last_size_scan_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_seen_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    notes: Mapped[str | None] = mapped_column(Text)
    lifecycle_tier: Mapped[str] = mapped_column(String, nullable=False, default="hot")
    archive_status: Mapped[str] = mapped_column(String, nullable=False, default="none")
    archive_uri: Mapped[str | None] = mapped_column(Text)
    backup_status: Mapped[str] = mapped_column(String, nullable=False, default="none")
    backup_excluded: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    last_backup_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    backup_snapshot_id: Mapped[str | None] = mapped_column(Text)
    metadata_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    owner: Mapped[User | None] = relationship(back_populates="owned_misc_storage_items")
    storage_root: Mapped[StorageRoot] = relationship(back_populates="misc_storage_items")
    parent_item: Mapped["MiscStorageItem | None"] = relationship(remote_side=[id], back_populates="child_items")
    child_items: Mapped[list["MiscStorageItem"]] = relationship(back_populates="parent_item")


class RawDatasetPosition(Base):
    __tablename__ = "raw_dataset_positions"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    raw_dataset_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("raw_datasets.id", ondelete="CASCADE"), nullable=False
    )
    position_key: Mapped[str] = mapped_column(String, nullable=False)
    display_name: Mapped[str] = mapped_column(String, nullable=False)
    description: Mapped[str | None] = mapped_column(Text)
    position_index: Mapped[int | None] = mapped_column(Integer)
    status: Mapped[str] = mapped_column(String, nullable=False, default="indexed")
    preview_status: Mapped[str] = mapped_column(String, nullable=False, default="missing")
    preview_artifact_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("artifacts.id", ondelete="SET NULL")
    )
    metadata_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    raw_dataset: Mapped[RawDataset] = relationship(back_populates="positions")
    preview_artifact: Mapped["Artifact | None"] = relationship()


class ExperimentProject(Base):
    __tablename__ = "experiment_projects"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    owner_user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL")
    )
    experiment_key: Mapped[str | None] = mapped_column(String, unique=True)
    title: Mapped[str] = mapped_column(String, nullable=False)
    visibility: Mapped[str] = mapped_column(String, nullable=False, default="private")
    status: Mapped[str] = mapped_column(String, nullable=False, default="indexed")
    summary: Mapped[str | None] = mapped_column(Text)
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    ended_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    total_raw_bytes: Mapped[int] = mapped_column(BIGINT, nullable=False, default=0)
    total_derived_bytes: Mapped[int] = mapped_column(BIGINT, nullable=False, default=0)
    last_indexed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    metadata_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    owner: Mapped[User | None] = relationship(back_populates="owned_experiment_projects")
    raw_links: Mapped[list["ExperimentRawLink"]] = relationship(back_populates="experiment_project")
    analysis_projects: Mapped[list["Project"]] = relationship(back_populates="experiment_project")
    publication_records: Mapped[list["ExternalPublicationRecord"]] = relationship(back_populates="experiment_project")


class ExperimentRawLink(Base):
    __tablename__ = "experiment_raw_links"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    experiment_project_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("experiment_projects.id", ondelete="CASCADE"), nullable=False
    )
    raw_dataset_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("raw_datasets.id", ondelete="CASCADE"), nullable=False
    )
    link_type: Mapped[str] = mapped_column(String, nullable=False, default="acquisition")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    experiment_project: Mapped[ExperimentProject] = relationship(back_populates="raw_links")
    raw_dataset: Mapped[RawDataset] = relationship(back_populates="experiment_links")


class AcquisitionSession(Base):
    __tablename__ = "acquisition_sessions"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    owner_user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL")
    )
    raw_dataset_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("raw_datasets.id", ondelete="SET NULL")
    )
    experiment_project_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("experiment_projects.id", ondelete="SET NULL")
    )
    session_key: Mapped[str] = mapped_column(String, nullable=False, unique=True)
    acquisition_label: Mapped[str] = mapped_column(String, nullable=False)
    microscope_name: Mapped[str | None] = mapped_column(String)
    status: Mapped[str] = mapped_column(String, nullable=False, default="draft")
    landing_storage_root_id: Mapped[int | None] = mapped_column(ForeignKey("storage_roots.id", ondelete="SET NULL"))
    landing_relative_path: Mapped[str | None] = mapped_column(Text)
    local_spool_path: Mapped[str | None] = mapped_column(Text)
    transfer_status: Mapped[str] = mapped_column(String, nullable=False, default="not_started")
    progress_percent: Mapped[float | None] = mapped_column(Float)
    metadata_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    acquisition_params_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    result_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    error_text: Mapped[str | None] = mapped_column(Text)
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_seen_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    owner: Mapped[User | None] = relationship(back_populates="acquisition_sessions")
    raw_dataset: Mapped[RawDataset | None] = relationship()
    experiment_project: Mapped[ExperimentProject | None] = relationship()
    landing_storage_root: Mapped[StorageRoot | None] = relationship(back_populates="acquisition_sessions")


class Project(Base):
    __tablename__ = "detecdiv_projects"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    experiment_project_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("experiment_projects.id", ondelete="SET NULL")
    )
    owner_user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL")
    )
    project_key: Mapped[str | None] = mapped_column(String, unique=True)
    project_name: Mapped[str] = mapped_column(String, nullable=False)
    notes: Mapped[str | None] = mapped_column(Text)
    visibility: Mapped[str] = mapped_column(String, nullable=False, default="private")
    status: Mapped[str] = mapped_column(String, nullable=False, default="indexed")
    health_status: Mapped[str] = mapped_column(String, nullable=False, default="ok")
    fov_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    roi_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    classifier_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    processor_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    pipeline_run_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    available_raw_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    missing_raw_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    run_json_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    h5_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    h5_bytes: Mapped[int] = mapped_column(BIGINT, nullable=False, default=0)
    latest_run_status: Mapped[str | None] = mapped_column(String)
    latest_run_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    project_mat_bytes: Mapped[int] = mapped_column(BIGINT, nullable=False, default=0)
    project_dir_bytes: Mapped[int] = mapped_column(BIGINT, nullable=False, default=0)
    estimated_raw_bytes: Mapped[int] = mapped_column(BIGINT, nullable=False, default=0)
    total_bytes: Mapped[int] = mapped_column(BIGINT, nullable=False, default=0)
    lifecycle_tier: Mapped[str] = mapped_column(String, nullable=False, default="hot")
    archive_status: Mapped[str] = mapped_column(String, nullable=False, default="none")
    archive_uri: Mapped[str | None] = mapped_column(Text)
    archive_compression: Mapped[str | None] = mapped_column(String)
    last_size_scan_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    metadata_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    backup_status: Mapped[str] = mapped_column(String, nullable=False, default="none")
    backup_excluded: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    last_backup_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    backup_snapshot_id: Mapped[str | None] = mapped_column(Text)
    storage_optimization_status: Mapped[str] = mapped_column(String, nullable=False, default="none")
    storage_optimization_run_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))
    storage_optimization_saved_bytes: Mapped[int] = mapped_column(BIGINT, nullable=False, default=0)
    storage_optimized_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    owner: Mapped[User | None] = relationship(back_populates="owned_projects")
    experiment_project: Mapped[ExperimentProject | None] = relationship(back_populates="analysis_projects")
    jobs: Mapped[list["Job"]] = relationship(back_populates="project")
    locations: Mapped[list["ProjectLocation"]] = relationship(back_populates="project")
    raw_links: Mapped[list["ProjectRawLink"]] = relationship(back_populates="project")
    acl_entries: Mapped[list["ProjectAcl"]] = relationship(back_populates="project")
    note_entries: Mapped[list["ProjectNote"]] = relationship(back_populates="project")
    group_memberships: Mapped[list["ProjectGroupMember"]] = relationship(back_populates="project")
    deletion_events: Mapped[list["ProjectDeletionEvent"]] = relationship(back_populates="project")
    locks: Mapped[list["ProjectLock"]] = relationship(back_populates="project")


class ProjectLocation(Base):
    __tablename__ = "project_locations"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    project_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("detecdiv_projects.id", ondelete="CASCADE"), nullable=False
    )
    storage_root_id: Mapped[int] = mapped_column(
        ForeignKey("storage_roots.id", ondelete="RESTRICT"), nullable=False
    )
    relative_path: Mapped[str] = mapped_column(String, nullable=False)
    project_file_name: Mapped[str | None] = mapped_column(String)
    access_mode: Mapped[str] = mapped_column(String, nullable=False, default="readwrite")
    is_preferred: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    project: Mapped[Project] = relationship(back_populates="locations")
    storage_root: Mapped[StorageRoot] = relationship(back_populates="project_locations")


class ProjectRawLink(Base):
    __tablename__ = "project_raw_links"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    project_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("detecdiv_projects.id", ondelete="CASCADE"), nullable=False
    )
    raw_dataset_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("raw_datasets.id", ondelete="CASCADE"), nullable=False
    )
    link_type: Mapped[str] = mapped_column(String, nullable=False, default="source")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    project: Mapped[Project] = relationship(back_populates="raw_links")
    raw_dataset: Mapped[RawDataset] = relationship(back_populates="project_links")


class ProjectAcl(Base):
    __tablename__ = "project_acl"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    project_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("detecdiv_projects.id", ondelete="CASCADE"), nullable=False
    )
    user_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="CASCADE"), nullable=False
    )
    access_level: Mapped[str] = mapped_column(String, nullable=False, default="viewer")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    project: Mapped[Project] = relationship(back_populates="acl_entries")
    user: Mapped[User] = relationship(back_populates="project_acl_entries")


class ProjectGroup(Base):
    __tablename__ = "project_groups"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    owner_user_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="CASCADE"), nullable=False
    )
    group_key: Mapped[str] = mapped_column(String, nullable=False)
    display_name: Mapped[str] = mapped_column(String, nullable=False)
    description: Mapped[str | None] = mapped_column(Text)
    metadata_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    owner: Mapped[User] = relationship(back_populates="project_groups")
    members: Mapped[list["ProjectGroupMember"]] = relationship(back_populates="group")


class ProjectGroupMember(Base):
    __tablename__ = "project_group_members"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    group_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("project_groups.id", ondelete="CASCADE"), nullable=False
    )
    project_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("detecdiv_projects.id", ondelete="CASCADE"), nullable=False
    )
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    group: Mapped[ProjectGroup] = relationship(back_populates="members")
    project: Mapped[Project] = relationship(back_populates="group_memberships")


class ProjectNote(Base):
    __tablename__ = "project_notes"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    project_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("detecdiv_projects.id", ondelete="CASCADE"), nullable=False
    )
    author_user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL")
    )
    note_text: Mapped[str] = mapped_column(Text, nullable=False)
    is_pinned: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    project: Mapped[Project] = relationship(back_populates="note_entries")
    author: Mapped[User | None] = relationship(back_populates="project_notes")


class ProjectDeletionEvent(Base):
    __tablename__ = "project_deletion_events"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    project_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("detecdiv_projects.id", ondelete="CASCADE"), nullable=False
    )
    requested_by_user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL")
    )
    status: Mapped[str] = mapped_column(String, nullable=False, default="previewed")
    delete_project_files: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    delete_linked_raw_data: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    reclaimable_bytes: Mapped[int] = mapped_column(BIGINT, nullable=False, default=0)
    preview_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    result_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    executed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    project: Mapped[Project] = relationship(back_populates="deletion_events")


class ProjectLock(Base):
    __tablename__ = "project_locks"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    project_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("detecdiv_projects.id", ondelete="CASCADE"), nullable=False
    )
    job_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("jobs.id", ondelete="SET NULL")
    )
    owner_user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL")
    )
    lock_kind: Mapped[str] = mapped_column(String, nullable=False, default="client_edit_lease")
    lock_scope: Mapped[str] = mapped_column(String, nullable=False, default="project")
    write_scope: Mapped[str] = mapped_column(String, nullable=False, default="project_update")
    status: Mapped[str] = mapped_column(String, nullable=False, default="active")
    holder_key: Mapped[str | None] = mapped_column(String)
    holder_host: Mapped[str | None] = mapped_column(String)
    reason: Mapped[str | None] = mapped_column(Text)
    metadata_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    heartbeat_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    released_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    project: Mapped[Project] = relationship(back_populates="locks")
    job: Mapped["Job | None"] = relationship(back_populates="project_locks")
    owner: Mapped[User | None] = relationship(back_populates="project_locks")


class IndexingJob(Base):
    __tablename__ = "indexing_jobs"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    requested_by_user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL")
    )
    owner_user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL")
    )
    source_kind: Mapped[str] = mapped_column(String, nullable=False, default="project_root")
    source_path: Mapped[str] = mapped_column(Text, nullable=False)
    storage_root_name: Mapped[str | None] = mapped_column(String)
    host_scope: Mapped[str] = mapped_column(String, nullable=False, default="server")
    root_type: Mapped[str] = mapped_column(String, nullable=False, default="project_root")
    visibility: Mapped[str] = mapped_column(String, nullable=False, default="private")
    clear_existing_for_root: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    status: Mapped[str] = mapped_column(String, nullable=False, default="queued")
    phase: Mapped[str] = mapped_column(String, nullable=False, default="queued")
    total_projects: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    scanned_projects: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    indexed_projects: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    failed_projects: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    deleted_projects: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    mat_files_seen: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    current_project_path: Mapped[str | None] = mapped_column(Text)
    message: Mapped[str | None] = mapped_column(Text)
    error_text: Mapped[str | None] = mapped_column(Text)
    metadata_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    result_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    heartbeat_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    requested_by: Mapped[User | None] = relationship(
        back_populates="requested_indexing_jobs", foreign_keys=[requested_by_user_id]
    )
    owner: Mapped[User | None] = relationship(
        back_populates="owned_indexing_jobs", foreign_keys=[owner_user_id]
    )


class Pipeline(Base):
    __tablename__ = "pipelines"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    pipeline_key: Mapped[str | None] = mapped_column(String, unique=True)
    display_name: Mapped[str] = mapped_column(String, nullable=False)
    version: Mapped[str] = mapped_column(String, nullable=False, default="1.0")
    runtime_kind: Mapped[str] = mapped_column(String, nullable=False, default="matlab")
    metadata_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )


class ExecutionTarget(Base):
    __tablename__ = "execution_targets"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    target_key: Mapped[str | None] = mapped_column(String, unique=True)
    display_name: Mapped[str] = mapped_column(String, nullable=False)
    target_kind: Mapped[str] = mapped_column(String, nullable=False)
    host_name: Mapped[str | None] = mapped_column(String)
    supports_gpu: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    supports_matlab: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    supports_python: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    status: Mapped[str] = mapped_column(String, nullable=False, default="online")
    metadata_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    worker_instances: Mapped[list["WorkerInstance"]] = relationship(
        back_populates="execution_target", cascade="all, delete-orphan"
    )


class Job(Base):
    __tablename__ = "jobs"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    project_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("detecdiv_projects.id", ondelete="SET NULL")
    )
    raw_dataset_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("raw_datasets.id", ondelete="SET NULL")
    )
    pipeline_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("pipelines.id", ondelete="SET NULL")
    )
    execution_target_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("execution_targets.id", ondelete="SET NULL")
    )
    requested_mode: Mapped[str] = mapped_column(String, nullable=False, default="auto")
    resolved_mode: Mapped[str | None] = mapped_column(String)
    status: Mapped[str] = mapped_column(String, nullable=False, default="queued")
    priority: Mapped[int] = mapped_column(Integer, nullable=False, default=100)
    requested_by: Mapped[str | None] = mapped_column(String)
    submitted_by_user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL")
    )
    requested_from_host: Mapped[str | None] = mapped_column(String)
    params_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    result_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    error_text: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    heartbeat_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    force_stop_requested_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    force_stop_requested_by: Mapped[str | None] = mapped_column(String)
    force_stop_requested_by_user_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))
    force_stopped_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    project: Mapped[Project | None] = relationship(back_populates="jobs")
    raw_dataset: Mapped[RawDataset | None] = relationship()
    artifacts: Mapped[list["Artifact"]] = relationship(back_populates="job")
    project_locks: Mapped[list[ProjectLock]] = relationship(back_populates="job")


class RunBugReport(Base):
    __tablename__ = "run_bug_reports"
    __table_args__ = (UniqueConstraint("job_id", "reporter_id"),)

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    job_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), ForeignKey("jobs.id", ondelete="SET NULL"))
    reporter_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL")
    )
    reporter_key: Mapped[str] = mapped_column(String, nullable=False)
    reviewed_by_user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL")
    )
    description: Mapped[str] = mapped_column(Text, nullable=False)
    evidence: Mapped[dict] = mapped_column(JSONB, nullable=False)
    status: Mapped[str] = mapped_column(String, nullable=False, default="open")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )


class ApiWorker(Base):
    __tablename__ = "api_workers"

    target_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("execution_targets.id", ondelete="CASCADE"), primary_key=True)
    enrollment_hash: Mapped[str | None] = mapped_column(String, unique=True)
    enrollment_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    token_hash: Mapped[str | None] = mapped_column(String, unique=True)
    last_seen_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    job_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), ForeignKey("jobs.id", ondelete="SET NULL"))
    lease_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    finished_lease_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))


class StorageOptimizationRun(Base):
    __tablename__ = "storage_optimization_runs"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    raw_dataset_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), ForeignKey("raw_datasets.id", ondelete="CASCADE"))
    project_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), ForeignKey("detecdiv_projects.id", ondelete="CASCADE"))
    requested_by_user_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"))
    requested_by: Mapped[str | None] = mapped_column(String)
    scope_kind: Mapped[str] = mapped_column(String, nullable=False)
    status: Mapped[str] = mapped_column(String, nullable=False, default="queued")
    codec: Mapped[str] = mapped_column(String, nullable=False, default="deflate")
    policy_version: Mapped[str] = mapped_column(String, nullable=False, default="v1")
    source_bytes: Mapped[int] = mapped_column(BIGINT, nullable=False, default=0)
    output_bytes: Mapped[int] = mapped_column(BIGINT, nullable=False, default=0)
    saved_bytes: Mapped[int] = mapped_column(BIGINT, nullable=False, default=0)
    total_files: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    completed_files: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    failed_files: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    metadata_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now())


class StorageOptimizationScanDirectory(Base):
    __tablename__ = "storage_optimization_scan_directories"
    __table_args__ = (
        UniqueConstraint("run_id", "relative_path", name="uq_storage_optimization_scan_directory_path"),
        Index("storage_optimization_scan_directories_pending_idx", "run_id", "status", "relative_path"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    run_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("storage_optimization_runs.id", ondelete="CASCADE"), nullable=False
    )
    relative_path: Mapped[str] = mapped_column(Text, nullable=False, default="")
    status: Mapped[str] = mapped_column(String, nullable=False, default="pending")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class StorageOptimizationFile(Base):
    __tablename__ = "storage_optimization_files"
    __table_args__ = (UniqueConstraint("run_id", "relative_path", name="uq_storage_optimization_files_run_path"),)

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    run_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("storage_optimization_runs.id", ondelete="CASCADE"), nullable=False)
    job_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), ForeignKey("jobs.id", ondelete="SET NULL"))
    relative_path: Mapped[str] = mapped_column(Text, nullable=False)
    file_format: Mapped[str] = mapped_column(String, nullable=False)
    status: Mapped[str] = mapped_column(String, nullable=False, default="pending")
    source_bytes: Mapped[int] = mapped_column(BIGINT, nullable=False, default=0)
    output_bytes: Mapped[int | None] = mapped_column(BIGINT)
    saved_bytes: Mapped[int] = mapped_column(BIGINT, nullable=False, default=0)
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    error_text: Mapped[str | None] = mapped_column(Text)
    verification_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now())
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class WorkerInstance(Base):
    __tablename__ = "worker_instances"
    __table_args__ = (UniqueConstraint("execution_target_id", "worker_instance", name="uq_worker_instances_target_instance"),)

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    execution_target_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("execution_targets.id", ondelete="CASCADE"), nullable=False
    )
    worker_instance: Mapped[str] = mapped_column(String, nullable=False)
    worker_host: Mapped[str | None] = mapped_column(String)
    process_id: Mapped[int | None] = mapped_column(Integer)
    host_cpu_count: Mapped[int | None] = mapped_column(Integer)
    available_cpu_count: Mapped[int | None] = mapped_column(Integer)
    current_job_cpu_cores: Mapped[float | None] = mapped_column(Float)
    health: Mapped[str] = mapped_column(String, nullable=False, default="online")
    current_job_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), ForeignKey("jobs.id", ondelete="SET NULL"))
    current_job_kind: Mapped[str | None] = mapped_column(String)
    current_job_status: Mapped[str | None] = mapped_column(String)
    current_job_started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_job_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), ForeignKey("jobs.id", ondelete="SET NULL"))
    last_job_status: Mapped[str | None] = mapped_column(String)
    last_error: Mapped[str | None] = mapped_column(Text)
    deployment_version: Mapped[str | None] = mapped_column(String)
    version_source: Mapped[str | None] = mapped_column(String)
    code_fingerprint: Mapped[str | None] = mapped_column(String)
    poll_interval_sec: Mapped[float | None] = mapped_column(Float)
    claimed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    execution_target: Mapped[ExecutionTarget] = relationship(back_populates="worker_instances")


class Artifact(Base):
    __tablename__ = "artifacts"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    job_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("jobs.id", ondelete="CASCADE"), nullable=False
    )
    artifact_kind: Mapped[str] = mapped_column(String, nullable=False)
    uri: Mapped[str] = mapped_column(Text, nullable=False)
    metadata_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    job: Mapped[Job] = relationship(back_populates="artifacts")


class StorageMigrationBatch(Base):
    __tablename__ = "storage_migration_batches"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    owner_user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL")
    )
    batch_name: Mapped[str] = mapped_column(String, nullable=False)
    source_kind: Mapped[str] = mapped_column(String, nullable=False)
    source_path: Mapped[str] = mapped_column(Text, nullable=False)
    storage_root_name: Mapped[str | None] = mapped_column(String)
    host_scope: Mapped[str] = mapped_column(String, nullable=False, default="server")
    root_type: Mapped[str] = mapped_column(String, nullable=False, default="legacy_root")
    strategy: Mapped[str] = mapped_column(String, nullable=False, default="discover_only")
    status: Mapped[str] = mapped_column(String, nullable=False, default="planned")
    metadata_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    summary_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    owner: Mapped[User | None] = relationship(back_populates="storage_migration_batches")
    items: Mapped[list["StorageMigrationItem"]] = relationship(back_populates="batch")


class StorageMigrationItem(Base):
    __tablename__ = "storage_migration_items"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    batch_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("storage_migration_batches.id", ondelete="CASCADE"), nullable=False
    )
    item_type: Mapped[str] = mapped_column(String, nullable=False)
    legacy_path: Mapped[str] = mapped_column(Text, nullable=False)
    legacy_key: Mapped[str | None] = mapped_column(String)
    display_name: Mapped[str] = mapped_column(String, nullable=False)
    status: Mapped[str] = mapped_column(String, nullable=False, default="planned")
    action: Mapped[str] = mapped_column(String, nullable=False, default="review")
    proposed_experiment_key: Mapped[str | None] = mapped_column(String)
    proposed_project_key: Mapped[str | None] = mapped_column(String)
    metadata_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    batch: Mapped[StorageMigrationBatch] = relationship(back_populates="items")


class ExternalPublicationRecord(Base):
    __tablename__ = "external_publication_records"
    __table_args__ = (
        UniqueConstraint(
            "experiment_project_id",
            "system_key",
            name="uq_external_publication_records_experiment_system",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    experiment_project_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("experiment_projects.id", ondelete="CASCADE"), nullable=False
    )
    system_key: Mapped[str] = mapped_column(String, nullable=False)
    status: Mapped[str] = mapped_column(String, nullable=False, default="pending")
    external_id: Mapped[str | None] = mapped_column(String)
    external_url: Mapped[str | None] = mapped_column(Text)
    payload_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    error_text: Mapped[str | None] = mapped_column(Text)
    last_attempt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    experiment_project: Mapped[ExperimentProject] = relationship(back_populates="publication_records")


class ExternalExperimentRecord(Base):
    __tablename__ = "external_experiment_records"
    __table_args__ = (
        UniqueConstraint("system_key", "external_id", name="uq_external_experiment_records_system_id"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    system_key: Mapped[str] = mapped_column(String, nullable=False)
    external_id: Mapped[str] = mapped_column(String, nullable=False)
    title: Mapped[str] = mapped_column(String, nullable=False)
    external_url: Mapped[str | None] = mapped_column(Text)
    owner_name: Mapped[str | None] = mapped_column(String)
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    updated_external_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    payload_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    last_synced_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    match_candidates: Mapped[list["ExternalMatchCandidate"]] = relationship(back_populates="external_experiment_record")


class LabguruYeastStrain(Base):
    __tablename__ = "labguru_yeast_strains"
    __table_args__ = (
        UniqueConstraint("external_id", name="uq_labguru_yeast_strains_external_id"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    external_id: Mapped[str] = mapped_column(String, nullable=False)
    name: Mapped[str] = mapped_column(String, nullable=False)
    sys_id: Mapped[str | None] = mapped_column(String)
    description: Mapped[str | None] = mapped_column(Text)
    owner_name: Mapped[str | None] = mapped_column(String)
    external_url: Mapped[str | None] = mapped_column(Text)
    search_fields_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    payload_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    search_text: Mapped[str] = mapped_column(Text, nullable=False, default="")
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    created_external_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    updated_external_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_synced_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    missing_since: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    stocks: Mapped[list["LabguruYeastStock"]] = relationship(
        back_populates="yeast_strain",
        cascade="all, delete-orphan",
    )


class LabguruStorageLocation(Base):
    __tablename__ = "labguru_storage_locations"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    external_id: Mapped[str] = mapped_column(String, nullable=False, unique=True)
    parent_external_id: Mapped[str | None] = mapped_column(String)
    name: Mapped[str] = mapped_column(String, nullable=False)
    location_type: Mapped[str | None] = mapped_column(String)
    external_url: Mapped[str | None] = mapped_column(Text)
    name_with_hierarchy: Mapped[str | None] = mapped_column(Text)
    payload_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    last_synced_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    missing_since: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )


class LabguruStorageBox(Base):
    __tablename__ = "labguru_storage_boxes"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    external_id: Mapped[str] = mapped_column(String, nullable=False, unique=True)
    storage_external_id: Mapped[str | None] = mapped_column(String)
    name: Mapped[str] = mapped_column(String, nullable=False)
    external_url: Mapped[str | None] = mapped_column(Text)
    rows: Mapped[int | None] = mapped_column(Integer)
    cols: Mapped[int | None] = mapped_column(Integer)
    payload_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    last_synced_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    missing_since: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )


class LabguruYeastStock(Base):
    __tablename__ = "labguru_yeast_stocks"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    yeast_strain_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("labguru_yeast_strains.id", ondelete="CASCADE"), nullable=False
    )
    external_id: Mapped[str] = mapped_column(String, nullable=False, unique=True)
    name: Mapped[str] = mapped_column(String, nullable=False)
    container_type: Mapped[str | None] = mapped_column(String)
    box_external_id: Mapped[str | None] = mapped_column(String)
    box_name: Mapped[str | None] = mapped_column(String)
    box_url: Mapped[str | None] = mapped_column(Text)
    position: Mapped[str | None] = mapped_column(String)
    owner_name: Mapped[str | None] = mapped_column(String)
    stored_by_name: Mapped[str | None] = mapped_column(String)
    stored_on: Mapped[date | None] = mapped_column(Date)
    external_url: Mapped[str | None] = mapped_column(Text)
    storage_path_json: Mapped[list] = mapped_column(JSONB, nullable=False, default=list)
    payload_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    updated_external_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_synced_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    missing_since: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    yeast_strain: Mapped[LabguruYeastStrain] = relationship(back_populates="stocks")


class ExternalUserRecord(Base):
    __tablename__ = "external_user_records"
    __table_args__ = (
        UniqueConstraint("system_key", "external_id", name="uq_external_user_records_system_id"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    system_key: Mapped[str] = mapped_column(String, nullable=False)
    external_id: Mapped[str] = mapped_column(String, nullable=False)
    display_name: Mapped[str] = mapped_column(String, nullable=False)
    email: Mapped[str | None] = mapped_column(String)
    payload_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    matched_user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL")
    )
    match_status: Mapped[str] = mapped_column(String, nullable=False, default="pending")
    last_synced_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    matched_user: Mapped[User | None] = relationship(back_populates="external_user_records")


class ExternalUserCredential(Base):
    __tablename__ = "external_user_credentials"
    __table_args__ = (
        UniqueConstraint("user_id", "system_key", name="uq_external_user_credentials_user_system"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="CASCADE"), nullable=False
    )
    system_key: Mapped[str] = mapped_column(String, nullable=False)
    credential_kind: Mapped[str] = mapped_column(String, nullable=False, default="api_token")
    encrypted_token: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[str] = mapped_column(String, nullable=False, default="stored")
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_verified_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_error: Mapped[str | None] = mapped_column(Text)
    metadata_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    user: Mapped[User] = relationship(back_populates="external_credentials")


class ExternalMatchCandidate(Base):
    __tablename__ = "external_match_candidates"
    __table_args__ = (
        UniqueConstraint(
            "raw_dataset_id",
            "system_key",
            "external_experiment_record_id",
            name="uq_external_match_candidates_raw_system_experiment",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    raw_dataset_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("raw_datasets.id", ondelete="CASCADE"), nullable=False
    )
    system_key: Mapped[str] = mapped_column(String, nullable=False)
    external_experiment_record_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("external_experiment_records.id", ondelete="CASCADE"), nullable=False
    )
    external_id: Mapped[str] = mapped_column(String, nullable=False)
    score: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    candidate_rank: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    status: Mapped[str] = mapped_column(String, nullable=False, default="proposed")
    match_method: Mapped[str] = mapped_column(String, nullable=False, default="deterministic_v1")
    evidence_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    reviewed_by_user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL")
    )
    reviewed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    raw_dataset: Mapped[RawDataset] = relationship(back_populates="external_match_candidates")
    external_experiment_record: Mapped[ExternalExperimentRecord] = relationship(back_populates="match_candidates")
    reviewed_by: Mapped[User | None] = relationship(back_populates="reviewed_external_match_candidates")


class StorageLifecycleEvent(Base):
    __tablename__ = "storage_lifecycle_events"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    raw_dataset_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("raw_datasets.id", ondelete="CASCADE"), nullable=False
    )
    requested_by_user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL")
    )
    event_kind: Mapped[str] = mapped_column(String, nullable=False)
    from_tier: Mapped[str | None] = mapped_column(String)
    to_tier: Mapped[str | None] = mapped_column(String)
    archive_status: Mapped[str | None] = mapped_column(String)
    reclaimable_bytes: Mapped[int] = mapped_column(BIGINT, nullable=False, default=0)
    metadata_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    raw_dataset: Mapped[RawDataset] = relationship(back_populates="lifecycle_events")
    requested_by: Mapped[User | None] = relationship(back_populates="requested_lifecycle_events")


class ArchivePolicyRun(Base):
    __tablename__ = "archive_policy_runs"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    triggered_by_user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL")
    )
    trigger_mode: Mapped[str] = mapped_column(String, nullable=False, default="manual")
    status: Mapped[str] = mapped_column(String, nullable=False, default="running")
    report_only: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    config_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    result_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    candidate_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    queued_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    skipped_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    total_reclaimable_bytes: Mapped[int] = mapped_column(BIGINT, nullable=False, default=0)
    error_text: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    triggered_by: Mapped[User | None] = relationship(back_populates="archive_policy_runs")


class MicroManagerIngestRun(Base):
    __tablename__ = "micromanager_ingest_runs"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    triggered_by_user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL")
    )
    trigger_mode: Mapped[str] = mapped_column(String, nullable=False, default="manual")
    status: Mapped[str] = mapped_column(String, nullable=False, default="running")
    report_only: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    config_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    result_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    candidate_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    ingested_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    experiment_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    skipped_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    error_text: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    triggered_by: Mapped[User | None] = relationship(back_populates="micromanager_ingest_runs")


class BackupRun(Base):
    __tablename__ = "backup_runs"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    triggered_by_user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL")
    )
    trigger_mode: Mapped[str] = mapped_column(String, nullable=False, default="manual")
    status: Mapped[str] = mapped_column(String, nullable=False, default="running")
    config_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    result_json: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    raw_datasets_total: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    raw_datasets_backed_up: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    raw_datasets_skipped: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    raw_datasets_failed: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    projects_total: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    projects_backed_up: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    projects_skipped: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    projects_failed: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    total_bytes_backed_up: Mapped[int] = mapped_column(BIGINT, nullable=False, default=0)
    error_text: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    triggered_by: Mapped[User | None] = relationship()


class BackupSnapshot(Base):
    __tablename__ = "backup_snapshots"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    snapshot_id: Mapped[str] = mapped_column(Text, nullable=False)
    time: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    hostname: Mapped[str] = mapped_column(Text, nullable=False, default="")
    tags: Mapped[list] = mapped_column(JSONB, nullable=False, default=list)
    paths: Mapped[list] = mapped_column(JSONB, nullable=False, default=list)
    raw_dataset_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("raw_datasets.id", ondelete="CASCADE"), nullable=True
    )
    project_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("detecdiv_projects.id", ondelete="CASCADE"), nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
