"""The browser returns an authorization code. Only the Vireo client that
started the sign-in can exchange it and persist the connection.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import config
from flask import Response, jsonify, request
from inat_oauth import CALLBACK, REGISTERED_URI, InatOAuth, OAuthError
from web.responses import json_error

if TYPE_CHECKING:
    from flask import Blueprint
    from flask.typing import ResponseReturnValue


def register_inat_oauth(blueprint: Blueprint) -> InatOAuth:
    oauth = InatOAuth(config.CONFIG_PATH)

    @blueprint.errorhandler(OAuthError)
    def oauth_error(exc: OAuthError) -> ResponseReturnValue:
        return json_error(str(exc), exc.status, code=exc.code)

    @blueprint.get("/api/inat/oauth")
    def oauth_status() -> ResponseReturnValue:
        attempt = request.args.get("attempt")
        if attempt:
            response = jsonify(ready=oauth.ready(attempt))
        else:
            account = oauth.account()
            response = jsonify(login=account.login, client_id=account.client_id, redirect_uri=REGISTERED_URI)
        response.cache_control.no_store = True
        return response

    @blueprint.post("/api/inat/oauth/start")
    def oauth_start() -> ResponseReturnValue:
        client_id = (request.json or {}).get("client_id")
        if not isinstance(client_id, str):
            return json_error("Enter the public application ID from iNaturalist.")
        result = oauth.start(client_id.strip(), int(request.environ["SERVER_PORT"]))
        response = jsonify(result)
        response.cache_control.no_store = True
        return response

    @blueprint.get(CALLBACK)
    def oauth_callback() -> ResponseReturnValue:
        # The system browser doesn't have the desktop webview's session.
        # Never reflect the query string or issue a Vireo cookie here.
        args = request.args
        code = args.get("code", "") if "error" not in args and len(args.getlist("code")) == 1 else ""
        state = args.get("state", "") if len(args.getlist("state")) == 1 else ""
        if request.method != "GET" or not oauth.callback(state, code):
            message = "This sign-in is invalid or expired. Start again in Vireo."
            status = 400
        else:
            message = ("Return to Vireo to finish connecting to iNaturalist." if code
                       else "Authorization was canceled. Return to Vireo to try again.")
            status = 200
        return Response(message, status=status, mimetype="text/plain", headers={"Cache-Control": "no-store"})

    @blueprint.post("/api/inat/oauth/finish")
    def oauth_finish() -> ResponseReturnValue:
        body = request.json or {}
        login = oauth.finish(body.get("attempt", ""), cancel=body.get("cancel") is True)
        return jsonify(login=login)

    @blueprint.post("/api/inat/oauth/disconnect")
    def oauth_disconnect() -> ResponseReturnValue:
        oauth.disconnect()
        return jsonify(ok=True)

    return oauth
