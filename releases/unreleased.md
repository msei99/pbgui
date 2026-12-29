# Unreleased

- Added the MIT license for PBGui to the repository root.
- The navigation and English and German guides now refer to PB9 without the experimental label. Compact navigation shows the number 9.

- **Update PBGui** now checks the target release before switching code and remembers completed migrations. Retry an interrupted update with the same button. Offline upgrade checks cover skipped releases and changes to service paths.
- **Update PBGui** migrates v2.18.3 masters to the new checkout in one run. Update the master before its VPS hosts. Service launchers and configuration templates move into packages and setup directories. Local data and settings keep their existing paths.
- Preserve restart paths for transient Vast jobs and the GPU pool during the checkout migration.
- Keep existing Cluster Sync peer restrictions when moving the SSH command and support monitoring older hosts during rollout.

- Switching PBGui versions on the master now restarts running PBRun and PBData services, including the first switch from the previous installer. Stopped workers stay stopped.

- PBGui updates and version switches now recognise untracked launchers from the old Streamlit installer and logs with a Streamlit startup banner. They leave these files in place. Custom scripts, unfamiliar logs and other local changes still block the update.

- Group Python implementations under `backend/` by domain. Keep service, SSH and detached worker entry points compatible with existing installations and preserve runtime data paths.
- Add `./install.sh` as a local shortcut to the web installer and move test dependencies to `tests/requirements.txt`.
- Limit automatic Telegram notifications to pushes on `stable`. Manual release notifications remain available.
