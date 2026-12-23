"""Check the folder and job history controls in Library tools."""


def run(session):
    session.goto("/library-tools")
    session.page.wait_for_selector("#wsFoldersContent", state="attached")
    session.page.wait_for_selector("#historyContent", state="attached")
    session.assert_that(
        not session.eval("!!document.querySelector('#workspacesContent, #newWorkspaceBtn')"),
        "Library tools should not offer workspace management",
    )
    session.screenshot("library-tools")
