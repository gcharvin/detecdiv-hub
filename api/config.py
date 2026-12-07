import getpass
from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    app_name: str = "DetecDiv Hub"
    environment: str = "dev"
    database_url: str = Field(
        default="postgresql+psycopg://detecdiv:detecdiv@localhost:5432/detecdiv_hub"
    )
    api_host: str = "127.0.0.1"
    api_port: int = 8000
    matlab_command: str = "matlab"
    matlab_repo_root: str = ""
    python_pipeline_interpreter: str = ""
    python_pipeline_data_root: str = ""
    python_pipeline_workspace: str = ""
    python_pipeline_weights: str = ""
    python_pipeline_active_weights: str = ""
    python_model_store_root: str = ""
    worker_api_data_root: str = ""
    worker_api_results_root: str = ""
    matlab_job_checkout_root: str = ""
    matlab_git_remote: str = "origin"
    matlab_git_branch: str = "unstable"
    indexing_target_key: str = ""
    worker_target_key: str = ""
    worker_instance: str = ""
    worker_claim_unassigned_jobs: bool = True
    worker_job_kinds: str = ""
    worker_excluded_job_kinds: str = ""
    worker_path_mappings: str = ""
    worker_enable_schedulers: bool = True
    systemd_env_file: str = "/etc/detecdiv-hub/detecdiv-hub.env"
    systemd_unit_dir: str = "/etc/systemd/system"
    systemd_service_user: str = Field(default_factory=getpass.getuser)
    log_level: str = "INFO"
    disk_monitor_paths: str = "/,/data"
    disk_warning_threshold_percent: int = 95
    assistant_enabled: bool = False
    assistant_qwen_base_url: str = ""
    assistant_qwen_model: str = ""
    assistant_request_timeout_sec: float = 90.0
    assistant_max_message_chars: int = 12000
    assistant_max_response_tokens: int = 2048
    assistant_gpu_arbitration_enabled: bool = False
    assistant_qwen_service_name: str = "detecdiv-qwen.service"
    assistant_systemctl_command: str = "/usr/bin/systemctl"
    assistant_sudo_command: str = "/usr/bin/sudo"
    worker_poll_interval_sec: float = 5.0
    default_user_key: str = "localdev"
    auto_provision_users: bool = True
    allow_legacy_user_key_auth: bool = True
    session_duration_hours: int = 168
    session_cookie_name: str = "detecdiv_hub_session"
    indexing_stale_after_minutes: int = 15
    default_publication_targets: str = "labguru,elabftw"
    labguru_enabled: bool = False
    labguru_base_url: str = "https://my.labguru.com"
    labguru_token: str = ""
    labguru_yeast_collection_name: str = "YeastStrains"
    external_credentials_secret: str = ""
    elabftw_enabled: bool = False
    elabftw_base_url: str = ""
    elabftw_token: str = ""
    default_archive_root: str = ""
    default_archive_compression: str = "zip"
    archive_policy_enabled: bool = False
    archive_policy_interval_minutes: int = 1440
    archive_policy_run_as_user_key: str = "localdev"
    archive_policy_older_than_days: int = 30
    archive_policy_min_total_bytes: int = 0
    archive_policy_limit: int = 25
    archive_policy_owner_key: str = ""
    archive_policy_search: str = ""
    archive_policy_lifecycle_tiers: str = "hot"
    archive_policy_archive_statuses: str = "none,restored,archive_failed,restore_failed"
    archive_policy_archive_uri: str = ""
    archive_policy_archive_compression: str = ""
    archive_policy_delete_hot_source: bool = False
    micromanager_ingest_enabled: bool = False
    micromanager_ingest_interval_minutes: int = 15
    micromanager_ingest_run_as_user_key: str = "micromanager-bot"
    micromanager_ingest_root: str = "/data/microscope/landing"
    micromanager_ingest_storage_root_name: str = ""
    micromanager_ingest_host_scope: str = "server"
    micromanager_ingest_visibility: str = "private"
    micromanager_ingest_settle_seconds: int = 300
    micromanager_ingest_max_datasets: int = 25
    micromanager_ingest_grouping_window_hours: int = 12
    micromanager_post_ingest_pipeline_key: str = ""
    micromanager_post_ingest_requested_mode: str = "server"
    micromanager_post_ingest_priority: int = 90
    raw_preview_artifact_root: str = ""
    raw_preview_ffmpeg_command: str = ""
    raw_preview_fps: int = 6
    raw_preview_frame_mode: str = "full"
    raw_preview_max_frames: int = 0
    raw_preview_max_dimension: int = 768
    raw_preview_binning_factor: int = 4
    raw_preview_crf: int = 24
    raw_preview_preset: str = "medium"
    raw_preview_include_existing: bool = False
    backup_repo: str = "/archive/detecdiv-backup"
    backup_passphrase: str = ""
    backup_enabled: bool = False
    backup_interval_minutes: int = 1440
    backup_run_as_user_key: str = "backup-bot"
    backup_include_raw_datasets: bool = True
    backup_include_projects: bool = True
    webserver_backup_root: str = "/data/webserver-labo"
    webserver_vm_backup_subdir: str = "archives"
    webserver_db_backup_subdir: str = "db-backups"
    webserver_vm_backup_frequency: str = "weekly"
    webserver_vm_backup_keep_recent: int = 5
    webserver_db_backup_frequency: str = "daily at 00:00 UTC"
    webserver_db_backup_retention_days: int = 30
    synology_dsm_base_url: str = ""
    synology_dsm_account: str = ""
    synology_dsm_password: str = ""
    synology_dsm_session: str = "DetecDivHub"
    synology_dsm_verify_tls: bool = True
    synology_dsm_timeout_sec: float = 10.0
    synology_ssh_enabled: bool = False
    synology_ssh_host: str = ""
    synology_ssh_port: int = 22
    synology_ssh_username: str = ""
    synology_ssh_password: str = ""
    synology_ssh_key_path: str = ""
    synology_ssh_timeout_sec: float = 10.0
    synology_ssh_synouser_command: str = "synouser"
    synology_ssh_use_sudo: bool = True
    synology_ssh_quota_command: str = "/usr/syno/sbin/synoquota"
    synology_ssh_quota_volume_id: str = "1"
    synology_ssh_share_quota_command: str = "/usr/syno/sbin/synosharequota"
    synology_ssh_quota_share: str = "homes"

    model_config = SettingsConfigDict(
        env_prefix="DETECDIV_HUB_",
        env_file=".env",
        extra="ignore",
    )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
