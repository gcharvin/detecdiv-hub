# Python compute releases

Open **Admin → General → Compute Releases**. The first supported profile is
the Python CPU worker attached over HTTPS. A package includes a Detective
revision, the model assets, and the versions required in the base runtime.

1. Select the ZIP in **Release package** and choose **Import package**.
2. Select the version and choose **Prepare on workers**. The Hub advertises it
   over the authenticated worker API. A worker downloads it in the background,
   verifies the SHA-256, probes its runtime and reports **Ready**.
3. Use **Refresh** to inspect preparation. **Publish for new runs** becomes
   available once an online worker reports the selected release ready.
4. Open the project in the Hub and select a run under **Pipeline runs**.
   **Compute release** displays the exact archive SHA-256 pinned to the job.

The worker installs into an individual directory under its local identity
volume. Subsequent jobs reuse that installation. Queued and running jobs keep
their pins. To roll back, select an older release, prepare it if necessary and
publish it again. The package store and worker caches retain older versions
for queued jobs and reruns. Projects and results still use shared storage.

## Publishing from a deployment job

Use the deployment script to import, prepare and publish a package. It
identifies an existing package by SHA-256 and reuses it on subsequent calls.
From the local WSL administrator session for the Windows test Hub:

```bash
python3 scripts/publish_compute_release.py --local-container detecdiv-standalone-api-1 \
  /mnt/c/Users/Gilles/Downloads/DetecDiv-Compute-CPU-2026-12-07.zip --publish
```

For a remote Hub, use the HTTPS address and an administrator session token
instead of the local Docker connection.

Build the package from an exact Detective commit and the desired model
artifacts using `scripts/build_compute_release.py`. Include the exact library
versions from the Python CPU worker base image in the `--base-package` options.
For HOCT, pass the published `release.json` from the common HOCT release.

```bash
python scripts/build_compute_release.py --detective-source "$DETECTIVE_CHECKOUT" \
  --commit "$DETECTIVE_SHA" --name "$RELEASE_NAME" --weights "$CELLPOSE_WEIGHTS" \
  --hoct "$HOCT_RELEASE_MANIFEST" --base-package 'cellpose=4.2.1.1' \
  --base-package 'torch=2.7.0+cpu' --base-package 'scikit-image=0.25.2' \
  --base-package 'numpy=2.4.6' --base-package 'scipy=1.17.1' release.zip
python scripts/publish_compute_release.py "$HUB_URL" release.zip --ca-file "$HUB_CA" --publish
```

Provide a Hub administrator session token in `DETECDIV_HUB_ADMIN_TOKEN` to
the deployment job. Omitting `--publish` leaves the release staged for
review in the web interface. When the base worker dependencies change,
deploy the new worker image while its current job is idle before publishing
a release that requires those dependencies.
