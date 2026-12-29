"""Put a photo's folder in Work Locally without copying any files."""


def work_locally(db, photo_id):
    folder = db.folders.get(db.photos.get(photo_id)["folder_id"])
    with db.transaction():
        db.local_folders.create_staging(folder["id"], 0)
        db.local_folders.add_mapping(folder["id"], {
            "folder_id": folder["id"], "source_path": folder["path"], "local_path": folder["path"] + "-local",
            "status": "ok", "is_root": 1,
        })
