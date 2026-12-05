use super::{
    GhCliDeliveryAuthority, SourceDeliveryError, SourceDeliveryCredential, SourcePushRequest,
    SourceRetentionRefRequest,
};

pub(super) async fn push_branch(
    authority: &GhCliDeliveryAuthority,
    request: &SourcePushRequest,
    credential: SourceDeliveryCredential<'_>,
) -> Result<(), SourceDeliveryError> {
    let credential = credential.with_github_git_token(credential.expose());
    authority
        .git_transport(&request.workspace, &request.target.repository)
        .push(&request.head_branch, &request.head_revision, credential)
        .await
}

pub(super) async fn push_retention_ref(
    authority: &GhCliDeliveryAuthority,
    request: &SourceRetentionRefRequest,
    credential: SourceDeliveryCredential<'_>,
) -> Result<(), SourceDeliveryError> {
    let credential = credential.with_github_git_token(credential.expose());
    let transport = authority.git_transport(&request.workspace, &request.target.repository);
    match request.update {
        crate::source_code_provider::SourceRetentionRefUpdate::Create => {
            transport
                .push_ref(&request.reference, &request.revision, credential)
                .await
        }
        crate::source_code_provider::SourceRetentionRefUpdate::Move => {
            let expected = transport
                .read_retention_ref(&request.reference, credential)
                .await?;
            transport
                .push_ref_updating(
                    crate::native_v2_delivery::transport::RetentionPush {
                        reference: &request.reference,
                        revision: &request.revision,
                        expected_old: expected.as_deref(),
                    },
                    credential,
                )
                .await
        }
    }
}

#[cfg(all(test, unix))]
#[path = "push/tests.rs"]
mod tests;
