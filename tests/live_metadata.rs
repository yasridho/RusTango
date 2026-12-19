//! Read-only account metadata checks, separate from credentialed session tests.

use chatango::client::{
    message_background, message_style, premium_expiration, premium_status, user_profile,
};

#[tokio::test]
#[ignore = "requires Chatango network access and BOT_PROFILE_ACCOUNT"]
async fn configured_account_metadata_can_be_read_without_a_room_or_pm_login() {
    let account = std::env::var("BOT_PROFILE_ACCOUNT").expect("set BOT_PROFILE_ACCOUNT");
    let (premium, style, profile, background) = tokio::join!(
        premium_status(&account),
        message_style(&account),
        user_profile(&account),
        message_background(&account),
    );
    let _premium = premium.expect("premium response must preserve its category");
    let _style = style.expect("saved style may be present or unavailable");
    let profile = profile.expect("configured account needs a public mini profile");
    let background = background.expect("configured account needs background metadata");
    assert_eq!(profile.account, account.trim().to_lowercase());
    assert_eq!(background.account, profile.account);
}

#[tokio::test]
#[ignore = "requires Chatango network access and BOT_PROFILE_ACCOUNT with a published expiration"]
async fn configured_account_premium_expiration_is_available_from_public_metadata() {
    let account = std::env::var("BOT_PROFILE_ACCOUNT").expect("set BOT_PROFILE_ACCOUNT");
    let profile = user_profile(&account).await.expect("public profile");
    let expected = profile
        .premium_expires_at
        .expect("profile needs a published expiration");
    let expiration = premium_expiration(&account)
        .await
        .expect("public expiration lookup");
    assert_eq!(expiration, Some(expected));
    println!("Public premium expiration: {expected}");
}
