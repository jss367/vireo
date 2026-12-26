import { byId } from './state.js';
import { registerPageHooks } from './shared.js';
import { bindFolderList, bindLocalFolderJobProgress, loadWsFolders } from './folders.js';
import { loadHistory, loadOrigins } from './history.js';
import { loadSubjectTypes, saveSubjectTypes } from './subject-types.js';

// vireo-work-locally.js re-renders the folder rows after every local-folder
// status load and job start.
registerPageHooks({ loadWsFolders: loadWsFolders });

byId('retrySubjectTypes').addEventListener('click', loadSubjectTypes);
byId('subjectTypesContent').addEventListener('change', () => { byId('subjectTypesStatus').textContent = ''; });
byId('saveSubjectTypesBtn').addEventListener('click', function() { saveSubjectTypes(); });
bindFolderList();
bindLocalFolderJobProgress();

loadWsFolders();
loadHistory();
loadOrigins();
loadSubjectTypes();
