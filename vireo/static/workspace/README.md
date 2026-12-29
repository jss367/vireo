# Folders and history

The module entry point for `/library-tools` is `boot.js`. It loads the catalog’s folder roots, subject types, recent jobs and imported history. Folder staging uses the shared local copy controls. Event handlers are registered in the page modules.

Removing a linked folder leaves independently imported photos in the Library. A failed folder or identification settings request can be retried in place. Identification controls stay disabled until the saved choices load.

Browse and Website share the view picker. Folders and history always operates on the catalog. Earlier selections in Imported history are read-only.
