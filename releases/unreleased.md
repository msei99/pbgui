# Unreleased

- Switching PBGui versions on the master now restarts running PBRun and PBData services, including the first switch from the previous installer. Stopped workers stay stopped.

- PBGui updates and version switches now recognise untracked launchers from the old Streamlit installer and logs with a Streamlit startup banner. They leave these files in place. Custom scripts, unfamiliar logs and other local changes still block the update.

- Group Python implementations under `backend/` by domain. Keep service, SSH and detached worker entry points compatible with existing installations and preserve runtime data paths.
- Add `./install.sh` as a local shortcut to the web installer and move test dependencies to `tests/requirements.txt`.
- Limit automatic Telegram notifications to pushes on `main`. Manual release notifications remain available.
