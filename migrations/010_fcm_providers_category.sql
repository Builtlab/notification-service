INSERT INTO configuration_category (id, code, name, description)
VALUES (
    'cat_fcm_providers',
    'fcm_providers',
    'FCM Push Providers',
    'Firebase Cloud Messaging HTTP v1 service account credentials (global or per app_id) with runtime hot-reload.'
)
ON CONFLICT (code) DO NOTHING;
