"""Scripted scrolling honors live motion preferences on each affected page."""
import pytest

from e2e.module_pages import import_page_modules


@pytest.mark.parametrize('surface', ['browse', 'import', 'settings', 'pipeline'])
def test_scripted_scroll_uses_current_motion_preference(live_server, page, surface):
    page.goto(f"{live_server['url']}/{surface}")
    page.wait_for_function("typeof preferredScrollBehavior === 'function'")
    page.evaluate('''() => {
      window.motionScrollCalls = [];
      const original = Element.prototype.scrollIntoView;
      Element.prototype.scrollIntoView = function(options) {
        motionScrollCalls.push({id: this.id, card: this.classList.contains('grid-card'), ...options});
        return original.call(this, options);
      };
    }''')
    if surface == 'browse':
        page.wait_for_selector('.grid-card')
    elif surface == 'import':
        # Import is a module page: its functions and state are module exports.
        import_page_modules(page, 'import', ['form', 'jobs', 'staging', 'state'])
        # Exercise the retry response without starting a filesystem job.
        page.evaluate('''() => {
          // A finished copy import the retry can rebuild its request from.
          pageModules.state.state.lastFinishedImportJob = {
            id: 'motion-parent', type: 'import', status: 'failed',
            config: {sources: ['/example'], destination: '/archive'},
          };
          // The retry's job stream stays silent; the loop below ends the job.
          window.EventSource = class { addEventListener() {} close() {} };
          const originalFetch = window.fetch;
          window.fetch = (url, ...args) => url === '/api/jobs/import-photos'
            ? Promise.resolve({ok: true, json: async () => ({job_id: 'motion-test'})})
            : originalFetch(url, ...args);
        }''')
    elif surface == 'settings':
        # Settings is a module page: the wizard's save is a module export.
        # Keep the real save-success scroll path while isolating persistence.
        page.route('**/api/config', lambda route: route.fulfill(json={'ok': True})
                   if route.request.method == 'POST' else route.continue_())
        page.route('**/api/remote-setup/mounts', lambda route: route.fulfill(json={'mounts': []}))
        import_page_modules(page, 'settings', ['nas-setup', 'state'])
        page.wait_for_function('!!pageModules.state.state.baseline.config')
    elif surface == 'pipeline':
        # Process is a module page: its error banner is a module export.
        import_page_modules(page, 'pipeline', ['progress'])
    for preference, behavior in [('no-preference', 'smooth'), ('reduce', 'auto'), ('no-preference', 'smooth')]:
        page.emulate_media(reduced_motion=preference)
        page.evaluate('motionScrollCalls = []')
        if surface == 'browse':
            page.evaluate('pageModules.keyboard.scrollToCard(0)')
            calls = page.evaluate('motionScrollCalls')
            assert len(calls) == 1 and calls[0]['card']
            assert calls[0]['block'] == 'nearest'
        elif surface == 'import':
            page.evaluate("pageModules.form.showError('Example validation failure', document.getElementById('destInput'))")
            page.evaluate("pageModules.staging.useStagingAsImportSource({source_root: '/example'})")
            # Simulate completion so each motion preference can start a retry.
            page.evaluate('''async () => {
              await pageModules.jobs.retryFailedImport();
              pageModules.state.state.activeJobId = null;
              pageModules.state.state.importStartPending = false;
            }''')
            calls = page.evaluate('motionScrollCalls')
            assert [(c['id'], c['block']) for c in calls] == [
                ('destInput', 'center'), ('sourceCard', 'start'), ('progressCard', 'center')]
        elif surface == 'settings':
            page.evaluate('''async () => {
              pageModules['nas-setup'].openNasWizard();
              await pageModules['nas-setup'].nwSave();
            }''')
            calls = page.evaluate('motionScrollCalls')
            assert len(calls) == 1 and calls[0]['id'] == 'cfgRemoteTargetsList'
            assert calls[0]['block'] == 'center'
        else:
            page.evaluate("pageModules.progress._showPipelineError(['Example pipeline failure'])")
            calls = page.evaluate('motionScrollCalls')
            assert len(calls) == 1 and calls[0]['id'] == 'pipelineErrorBanner'
            assert calls[0]['block'] == 'nearest'
        assert all(c['behavior'] == behavior for c in calls)


def test_browse_deep_link_uses_current_motion_preference(live_server, page):
    photo_id = live_server['data']['photos'][0]
    page.goto(f"{live_server['url']}/browse")
    page.wait_for_selector('.grid-card')
    page.evaluate('''() => {
      window.deepLinkScrollCalls = [];
      const original = Element.prototype.scrollIntoView;
      Element.prototype.scrollIntoView = function(options) {
        if (this.classList.contains('grid-card')) deepLinkScrollCalls.push(options);
        return original.call(this, options);
      };
    }''')
    for preference, behavior in [('no-preference', 'smooth'), ('reduce', 'auto'), ('no-preference', 'smooth')]:
        page.emulate_media(reduced_motion=preference)
        page.evaluate('deepLinkScrollCalls = []')
        page.evaluate('id => pageModules.boot._runPhotoDeepLink(id)', photo_id)
        assert page.evaluate('deepLinkScrollCalls') == [{'block': 'center', 'behavior': behavior}]
