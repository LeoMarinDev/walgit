//! Admin endpoints: `PUT /{owner}/{repo}` (create), `DELETE /{owner}/{repo}`
//! (delete manifest + prefix objects), `GET /` (list repos, text/plain).

use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use walgit_git::ObjectFormat;

use crate::AppState;
use crate::error::ApiError;
use crate::repo::RepoRoute;
use crate::smart::wal_err;

/// The storage ID of the repository, or [`NO_STORAGE_ID`].
pub const STORAGE_HEADER: &str = "walgit-storage-id";
/// Names a repository without a storage ID, in the header and in the query of a DELETE.
const NO_STORAGE_ID: &str = "none";

pub(crate) fn storage_header(handle: &walgit_wal::RepoHandle) -> [(&'static str, String); 1] {
    let id = match handle.storage_id() {
        "" => NO_STORAGE_ID,
        id => id,
    };
    [(STORAGE_HEADER, id.to_owned())]
}

/// `?storage_id=`: the repository that a DELETE means. A client with an empty variable
/// must get an error, and never a delete without the check.
fn expected_storage(query: &str) -> Result<Option<String>, ApiError> {
    let url = reqwest::Url::parse(&format!("http://localhost/?{query}"))
        .map_err(|_| ApiError::BadRequest("invalid query".into()))?;
    let mut values = url
        .query_pairs()
        .filter_map(|(key, value)| (key == "storage_id").then_some(value));
    let Some(value) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(ApiError::BadRequest("more than one storage_id".into()));
    }
    if value == NO_STORAGE_ID {
        return Ok(Some(String::new()));
    }
    if !walgit_wal::is_storage_id(&value) {
        return Err(ApiError::BadRequest("invalid storage_id".into()));
    }
    Ok(Some(value.into_owned()))
}

/// `PUT /{owner}/{repo}` — create repo. 201 on new, 409 if it exists.
pub async fn create(
    st: &AppState,
    route: &RepoRoute,
    headers: &HeaderMap,
    query: &str,
) -> Result<Response, ApiError> {
    let _principal = st.auth.require_write(headers).await.map_err(auth_err)?;
    let format = match query
        .split('&')
        .find_map(|part| part.strip_prefix("object_format="))
    {
        Some("sha256") => ObjectFormat::Sha256,
        Some("sha1") => ObjectFormat::Sha1,
        Some(other) => {
            return Err(ApiError::BadRequest(format!(
                "unsupported object format: {other}"
            )));
        }
        None => ObjectFormat::from(st.cfg.git.object_format),
    };
    match st.registry.create(&route.id, format).await {
        Ok(h) => Ok((StatusCode::CREATED, storage_header(&h), "created").into_response()),
        Err(walgit_wal::WalError::AlreadyExists) => {
            Ok((StatusCode::CONFLICT, "already exists").into_response())
        }
        Err(e) => Err(wal_err(e)),
    }
}

/// `DELETE /{owner}/{repo}` — admin-only deletion of the repository and its objects. With
/// `?storage_id=`, only the repository with this ID; 412 if the name has another one.
pub async fn delete(
    st: &AppState,
    route: &RepoRoute,
    headers: &HeaderMap,
    query: &str,
) -> Result<Response, ApiError> {
    let _principal = st.auth.require_admin(headers).await.map_err(auth_err)?;
    let expected = expected_storage(query)?;
    let deleted = st.registry.delete_if(&route.id, expected.as_deref()).await;
    deleted.map_err(wal_err)?;
    Ok((StatusCode::NO_CONTENT, "").into_response())
}

/// `GET /` — list repos as text/plain, one `owner/name` per line.
pub async fn list_repos(st: &AppState, headers: &HeaderMap) -> Result<Response, ApiError> {
    let _ = st.auth.require_read(headers).await.map_err(auth_err)?;
    let repos = st.registry.list().await.map_err(wal_err)?;
    let body = repos
        .into_iter()
        .map(|r| r.to_string())
        .collect::<Vec<_>>()
        .join("\n");
    Ok((
        StatusCode::OK,
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; charset=utf-8",
        )],
        body,
    )
        .into_response())
}

fn auth_err(e: crate::auth::AuthError) -> ApiError {
    match e {
        crate::auth::AuthError::Invalid | crate::auth::AuthError::Unauthorized => {
            ApiError::Unauthorized
        }
        crate::auth::AuthError::Forbidden => ApiError::Forbidden,
        crate::auth::AuthError::Unavailable => {
            ApiError::ServiceUnavailable("auth provider unavailable".into())
        }
    }
}
