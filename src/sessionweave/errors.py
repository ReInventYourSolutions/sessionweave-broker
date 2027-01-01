from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum


class ErrorCode(StrEnum):
    NOT_IN_SESSION = "not_in_session"
    ALREADY_IN_SESSION = "already_in_session"
    SESSION_NOT_FOUND = "session_not_found"
    SESSION_FULL = "session_full"
    PAYLOAD_TOO_LARGE = "payload_too_large"
    INVALID_DISPATCH_FILTERS = "invalid_dispatch_filters"
    INVALID_TARGETS = "invalid_targets"
    COMMAND_NOT_FOUND = "command_not_found"
    NOT_A_RECIPIENT = "not_a_recipient"
    ALREADY_RESPONDED = "already_responded"
    PARTICIPANT_NOT_FOUND = "participant_not_found"
    INVALID_CONFIG = "invalid_config"
    INVALID_DELIVERY_MODE = "invalid_delivery_mode"
    WAIT_ALREADY_IN_FLIGHT = "wait_already_in_flight"
    PARTICIPANT_EVICTED = "participant_evicted"
    TOO_MANY_WAITS = "too_many_waits"
    PERMISSION_DENIED = "permission_denied"
    NO_HISTORY = "no_history"
    PERSISTENCE_FAILED = "persistence_failed"
    PERSISTENCE_CORRUPTED = "persistence_corrupted"
    TOKEN_NOT_FOUND = "token_not_found"
    RATE_LIMITED = "rate_limited"
    PARTICIPANT_PAUSED = "participant_paused"
    PARTICIPANT_REMOVED = "participant_removed"
    INVALID_REQUEST = "invalid_request"
    NOTE_NOT_FOUND = "note_not_found"
    ACCOUNT_TOKEN_REQUIRED = "account_token_required"
    INVALID_ACCOUNT_TOKEN = "invalid_account_token"
    ACCOUNT_NOT_FOUND = "account_not_found"
    ACCOUNT_NAME_TAKEN = "account_name_taken"
    ACCOUNTS_UNAVAILABLE = "accounts_unavailable"
    SESSION_SUSPENDED = "session_suspended"
    ACCOUNT_SESSION_LIMIT = "account_session_limit"
    ACCOUNT_TOKEN_LIMIT = "account_token_limit"
    NETWORK_NOT_APPROVED = "network_not_approved"
    APPROVAL_NOT_FOUND = "approval_not_found"
    PROFILE_NOT_FOUND = "profile_not_found"
    NO_FREE_SLOT = "no_free_slot"
    LAUNCH_LIMIT = "launch_limit"
    LAUNCH_NOT_FOUND = "launch_not_found"
    LAUNCHER_NOT_FOUND = "launcher_not_found"
    DEFINITION_NOT_FOUND = "definition_not_found"
    OUTSIDE_CEILING = "outside_ceiling"
    DEFINITIONS_UNAVAILABLE = "definitions_unavailable"
    LAUNCHER_CAPABILITY_MISSING = "launcher_capability_missing"
    DEFINITION_IN_USE = "definition_in_use"
    DEFINITION_ID_CONFLICT = "definition_id_conflict"
    DEFINITION_LIMIT = "definition_limit"
    DEFINITIONS_BUDGET = "definitions_budget"
    LAUNCHER_ONLINE = "launcher_online"
    LAUNCHER_OFFLINE = "launcher_offline"
    LAUNCHER_TIMEOUT = "launcher_timeout"
    LAUNCHER_BAD_REPLY = "launcher_bad_reply"
    PATH_NOT_FOUND = "path_not_found"
    COMPOSITION_NOT_FOUND = "composition_not_found"
    COMPOSITIONS_UNAVAILABLE = "compositions_unavailable"
    COMPOSITION_ENDED = "composition_ended"
    REPORT_NOT_DELIVERED = "report_not_delivered"
    REPORT_MISSING = "report_missing"
    REPORT_CHANGED = "report_changed"
    QUESTION_NOT_FOUND = "question_not_found"
    COMPOSITION_LIMIT = "composition_limit"
    MEMBER_STILL_STOPPING = "member_still_stopping"
    LAUNCH_FAILED = "launch_failed"
    APPROVAL_DECIDED = "approval_decided"
    APPROVAL_FORBIDDEN = "approval_forbidden"
    APPROVAL_NOT_LAUNCHED_AGENT = "approval_not_launched_agent"
    APPROVAL_PENDING_LIMIT = "approval_pending_limit"
    APPROVAL_INVALID = "approval_invalid"
    REMOTE_SESSION_NOT_FOUND = "remote_session_not_found"
    REMOTE_SESSION_ID_TAKEN = "remote_session_id_taken"
    REMOTE_SESSION_ID_INVALID = "remote_session_id_invalid"
    REMOTE_SESSION_UNREACHABLE = "remote_session_unreachable"
    REMOTE_SESSION_LIMIT = "remote_session_limit"
    PERMISSION_ANSWERED = "permission_answered"
    PERMISSION_EXPIRED = "permission_expired"
    PERMISSION_FORBIDDEN = "permission_forbidden"
    DEVICE_LOGIN_NOT_FOUND = "device_login_not_found"
    DEVICE_LOGIN_DECIDED = "device_login_decided"
    DEVICE_LOGIN_LIMIT = "device_login_limit"
    DEVICE_LOGIN_FAILED = "device_login_failed"
    ACCOUNT_NOT_ACTIVE = "account_not_active"


@dataclass(slots=True)
class ToolError(Exception):
    code: ErrorCode
    message: str

    def __str__(self) -> str:
        return f"{self.code.value}: {self.message}"

    def to_dict(self) -> dict[str, str]:
        return {"code": self.code.value, "message": self.message}


NETWORK_NOT_APPROVED_MESSAGE = (
    "this token is not approved for your network; "
    "the account owner has been asked to approve it"
)
