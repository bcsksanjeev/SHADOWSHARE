use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum TransferDirection {
    Outbound,
    Inbound,
}

impl TransferDirection {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Outbound => "Outbound",
            Self::Inbound => "Inbound",
        }
    }

    pub fn from_db_str(s: &str) -> Self {
        match s {
            "Outbound" => Self::Outbound,
            _ => Self::Inbound,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum TransferStatus {
    PendingApproval,
    Transferring,
    Verifying,
    Completed,
    Rejected,
    Cancelled,
    Failed,
}

impl TransferStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::PendingApproval => "PendingApproval",
            Self::Transferring => "Transferring",
            Self::Verifying => "Verifying",
            Self::Completed => "Completed",
            Self::Rejected => "Rejected",
            Self::Cancelled => "Cancelled",
            Self::Failed => "Failed",
        }
    }

    pub fn from_db_str(s: &str) -> Self {
        match s {
            "PendingApproval" => Self::PendingApproval,
            "Transferring" => Self::Transferring,
            "Verifying" => Self::Verifying,
            "Completed" => Self::Completed,
            "Rejected" => Self::Rejected,
            "Cancelled" => Self::Cancelled,
            _ => Self::Failed,
        }
    }

    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Rejected | Self::Cancelled | Self::Failed
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum VerificationStatus {
    Pending,
    Verified,
    Failed,
    NotApplicable,
}

impl VerificationStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "Pending",
            Self::Verified => "Verified",
            Self::Failed => "Failed",
            Self::NotApplicable => "NotApplicable",
        }
    }

    pub fn from_db_str(s: &str) -> Self {
        match s {
            "Pending" => Self::Pending,
            "Verified" => Self::Verified,
            "Failed" => Self::Failed,
            _ => Self::NotApplicable,
        }
    }
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LocalFileInfo {
    pub path: String,
    pub file_name: String,
    pub file_size: u64,
    pub file_type: String,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PendingIncomingTransfer {
    pub transfer_id: String,
    pub peer_id: String,
    pub file_name: String,
    pub file_size: u64,
    pub file_type: String,
    pub destination_dir: String,
    pub received_at_ms: u64,
    pub expires_at_ms: u64,
    pub remaining_seconds: u64,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TransferRecord {
    pub transfer_id: String,
    pub direction: TransferDirection,
    pub peer_id: String,
    pub file_name: String,
    pub file_size: u64,
    pub file_type: String,
    pub bytes_transferred: u64,
    pub speed_bytes_per_sec: u64,
    pub eta_seconds: Option<u64>,
    pub sha256: Option<String>,
    pub verification_status: VerificationStatus,
    pub status: TransferStatus,
    pub destination_path: Option<String>,
    pub error_reason: Option<String>,
    pub created_at_ms: u64,
    pub completed_at_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TransfersSnapshot {
    pub pending_incoming: Vec<PendingIncomingTransfer>,
    pub active_transfers: Vec<TransferRecord>,
    pub completed_transfers: Vec<TransferRecord>,
    pub download_dir: String,
    pub history_db_status: String,
}
