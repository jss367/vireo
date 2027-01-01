"""iNaturalist API client for Vireo."""

from datetime import UTC, datetime
from urllib.parse import urlencode

import requests

INAT_API = "https://api.inaturalist.org/v1"
INAT_RAILS = "https://www.inaturalist.org"
INAT_TIMEOUT = 30  # seconds, for API calls
INAT_UPLOAD_TIMEOUT = (10, 120)  # (connect, read) for photo uploads
OBSERVATION_PAGES = 5  # of 200 observations, for one search by date


class InatAuthError(Exception):
    """Raised when iNat token is invalid or expired."""
    pass


class InatApiError(Exception):
    """Raised when iNat API returns a non-auth error."""
    pass


class InatPartialUploadError(InatApiError):
    """Raised when the observation exists but attaching the photo failed."""

    def __init__(self, message, observation_id, observation_url):
        super().__init__(message)
        self.observation_id = observation_id
        self.observation_url = observation_url


def _headers(token):
    return {"Authorization": f"Bearer {token}"}


def validate_token(token):
    """Return the iNat user, or ``None`` only for an invalid token."""
    try:
        resp = requests.get(
            f"{INAT_RAILS}/users/edit.json",
            headers=_headers(token),
            timeout=INAT_TIMEOUT,
        )
    except requests.RequestException as exc:
        raise InatApiError(f"Could not contact iNaturalist: {exc}") from exc
    if resp.status_code == 200:
        try:
            user = resp.json()
        except ValueError as exc:
            raise InatApiError(
                "iNaturalist returned an invalid token-validation response",
            ) from exc
        if not isinstance(user, dict):
            raise InatApiError(
                "iNaturalist returned an invalid token-validation response",
            )
        return user
    if resp.status_code in (401, 403):
        return None
    raise InatApiError(
        f"iNaturalist API error ({resp.status_code}): {resp.text[:200]}",
    )


def create_observation(token, taxon_name=None, observed_on=None,
                       latitude=None, longitude=None,
                       description=None, geoprivacy="open", taxon_id=None, tags=None,
                       positional_accuracy=None):
    """Create an iNaturalist observation. Returns observation dict."""
    obs = {}
    if taxon_name:
        obs["species_guess"] = taxon_name
    if taxon_id is not None:
        obs["taxon_id"] = taxon_id
    if observed_on:
        obs["observed_on_string"] = observed_on
    if latitude is not None and longitude is not None:
        obs["latitude"] = latitude
        obs["longitude"] = longitude
        if positional_accuracy is not None:
            obs["positional_accuracy"] = positional_accuracy
    if description:
        obs["description"] = description
    if tags:
        # The Rails observation endpoint expects a comma-delimited tag_list.
        obs["tag_list"] = ", ".join(f'"{tag}"' if "," in tag else tag for tag in tags)
    if geoprivacy and geoprivacy != "open":
        obs["geoprivacy"] = geoprivacy

    resp = requests.post(
        f"{INAT_RAILS}/observations.json",
        json={"observation": obs},
        headers=_headers(token),
        timeout=INAT_TIMEOUT,
    )
    if resp.status_code == 401:
        raise InatAuthError("iNaturalist token is invalid or expired. Please refresh it in Settings.")
    if resp.status_code not in (200, 201):
        raise InatApiError(f"iNaturalist API error ({resp.status_code}): {resp.text[:200]}")
    data = resp.json()
    # Rails API returns a list with one observation
    if isinstance(data, list):
        return data[0]
    return data


def upload_photo(token, observation_id, photo_path):
    """Attach a photo file to an existing observation."""
    with open(photo_path, "rb") as f:
        resp = requests.post(
            f"{INAT_RAILS}/observation_photos.json",
            files={"file": f},
            data={"observation_photo[observation_id]": observation_id},
            headers=_headers(token),
            timeout=INAT_UPLOAD_TIMEOUT,
        )
    if resp.status_code == 401:
        raise InatAuthError("iNaturalist token is invalid or expired.")
    if resp.status_code not in (200, 201):
        raise InatApiError(f"Photo upload failed ({resp.status_code}): {resp.text[:200]}")
    return resp.json()


def upload_for_review(token, photo_path, *, taxon_id, taxon_name, observed_on, latitude, longitude,
                      positional_accuracy=None):
    """Upload an unattached photo and return the unsaved new-observation form."""
    try:
        with open(photo_path, "rb") as photo:
            response = requests.post(
                f"{INAT_RAILS}/photos.json", files={"file": ("photo.jpg", photo, "image/jpeg")},
                headers=_headers(token), timeout=INAT_UPLOAD_TIMEOUT, allow_redirects=False,
            )
    except requests.RequestException as exc:
        raise InatApiError("Could not confirm the photo upload. No observation was created.") from exc
    if response.status_code in (401, 403):
        raise InatAuthError("iNaturalist token is invalid or expired.")
    if response.status_code not in (200, 201):
        raise InatApiError(f"Photo upload failed ({response.status_code}).")
    try:
        photo_id = response.json()["id"]
        if type(photo_id) is not int or photo_id <= 0:
            raise ValueError
    except (ValueError, KeyError, TypeError) as exc:
        raise InatApiError("iNaturalist did not return a photo ID. No observation was created.") from exc

    # ObservationsController#new syncs local_photo_id before applying these
    # overrides. The separate /observations/upload page does not read them.
    params = {"local_photo_id": photo_id}
    if taxon_id:
        params["taxon_id"] = taxon_id
    elif taxon_name:
        params["taxon_name"] = taxon_name
    if observed_on:
        params["observed_on_string"] = observed_on
    if latitude is not None and longitude is not None:
        params.update(latitude=latitude, longitude=longitude)
        if positional_accuracy is not None:
            params["positional_accuracy"] = positional_accuracy
    return f"{INAT_RAILS}/observations/new?{urlencode(params)}"


def submit_observation(token, photo_path, taxon_name=None, observed_on=None,
                       latitude=None, longitude=None,
                       description=None, geoprivacy="open", taxon_id=None, tags=None,
                       positional_accuracy=None):
    """Create observation + upload photo. Returns (observation_id, observation_url).

    Note: If create_observation succeeds but upload_photo fails, the observation
    will exist on iNaturalist without a photo. The caller should handle this case.
    """
    obs = create_observation(
        token, taxon_name=taxon_name, observed_on=observed_on,
        taxon_id=taxon_id,
        latitude=latitude, longitude=longitude, positional_accuracy=positional_accuracy,
        description=description, geoprivacy=geoprivacy, tags=tags,
    )
    obs_id = obs["id"]
    obs_url = obs.get("uri")
    if not isinstance(obs_url, str) or not obs_url.strip():
        obs_url = f"{INAT_RAILS}/observations/{obs_id}"
    try:
        upload_photo(token, obs_id, photo_path)
    except (InatApiError, InatAuthError) as e:
        # A 401 during upload (token revoked/expired between create and upload)
        # is not a subclass of InatApiError, so wrap it here too — otherwise the
        # observation exists without a photo and the route loses obs_url.
        raise InatPartialUploadError(
            f"{e} Observation was created without a photo.",
            observation_id=obs_id,
            observation_url=obs_url,
        ) from e
    except requests.RequestException as e:
        # Timeout / ConnectionError / SSLError etc. after the observation was
        # created leaves a photo-less observation on iNaturalist. Surface the
        # recovery URL instead of returning an unhandled 500.
        raise InatPartialUploadError(
            f"Photo upload request failed ({e}). Observation was created without a photo.",
            observation_id=obs_id,
            observation_url=obs_url,
        ) from e
    return obs_id, obs_url


def _public_page(path, params=None, token=None):
    try:
        response = requests.get(f"{INAT_API}/{path}", params=params, timeout=INAT_TIMEOUT,
                                headers=_headers(token) if token else None)
        # The observation search answers 422 for a username it does not know.
        if response.status_code in (404, 422):
            raise InatApiError("iNaturalist could not find that account.")
        response.raise_for_status()
        return response.json()
    except (requests.RequestException, ValueError) as exc:
        raise InatApiError(f"Could not read observations from iNaturalist: {exc}") from exc


def observations_between(login, start, end, token=None):
    """Return ``(observations, total)`` for one account's observation dates ``start`` to ``end``.

    Reads at most ``OBSERVATION_PAGES`` pages, so ``total`` can exceed the
    rows returned. With the account's own token iNaturalist adds the exact
    point of a private or obscured observation as ``private_location``. It
    treats an expired token as no token, without an error.
    """
    params = {"user_id": login, "d1": start, "d2": end, "order_by": "id", "order": "desc",
              "per_page": 200, "page": 1}
    rows = {}
    try:
        while True:
            data = _public_page("observations", params, token)
            total = data["total_results"]
            rows.update((row["id"], row) for row in data["results"])
            if not data["results"] or params["page"] * params["per_page"] >= total:
                return list(rows.values()), len(rows)
            if params["page"] == OBSERVATION_PAGES:
                return list(rows.values()), total
            params["page"] += 1
    except (KeyError, TypeError) as exc:
        raise InatApiError("iNaturalist returned incomplete observation data.") from exc


def _read_species_counts(user_id, area=None):
    params = {"user_id": user_id, "quality_grade": "casual,needs_id,research",
              "per_page": 500, "page": 1}
    if area:
        params.update(area)
    seen = set()
    covered = set()
    expected_total = None
    while True:
        data = _public_page("observations/species_counts", params)
        total = data["total_results"]
        if expected_total is None:
            expected_total = total
        elif total != expected_total:
            raise InatApiError("The observation list changed during refresh. Try again.")
        for row in data["results"]:
            taxon = row["taxon"]
            seen.add(taxon["id"])
            covered.add(taxon["id"])
            covered.update(taxon["ancestor_ids"])
        if len(seen) == total:
            return seen, covered, params["page"] > 1
        if not data["results"] or params["page"] * data["per_page"] >= total:
            raise InatApiError("The observation list changed during refresh. Try again.")
        params["page"] += 1


def account_species(login, area=None):
    """Fetch a complete observer snapshot, including ancestors of finer identifications."""
    try:
        accounts = _public_page(f"users/{login}")["results"]
        account = next((u for u in accounts if u["login"].casefold() == login.casefold()), None)
        if account is None:
            raise InatApiError("iNaturalist could not find that account.")
        observed, covered, paginated = _read_species_counts(account["id"], area)
        if paginated:
            confirmed, confirmed_coverage, _ = _read_species_counts(account["id"], area)
            if observed != confirmed or covered != confirmed_coverage:
                raise InatApiError("The observation list changed during refresh. Try again.")
    except (KeyError, TypeError, AttributeError) as exc:
        raise InatApiError("iNaturalist returned incomplete observation data.") from exc
    return {"login": account["login"], "taxon_ids": sorted(covered),
            "refreshed_at": datetime.now(UTC).isoformat()}


TAXA_PER_REQUEST = 30  # the most IDs iNaturalist's taxa endpoint takes at once
BELOW_SPECIES = "subspecies,variety,form"
SUBSPECIES_PAGES = 50  # of 200: iNaturalist answers no search past 10,000 results


def _taxa_page(path, **params):
    try:
        response = requests.get(f"{INAT_API}/{path}", params={"locale": "en", **params}, timeout=INAT_TIMEOUT)
        response.raise_for_status()
        return [(row["id"], row["name"], row.get("preferred_common_name"), row.get("ancestor_ids") or [])
                for row in response.json()["results"]]
    except (requests.RequestException, ValueError, KeyError, TypeError, AttributeError) as exc:
        raise InatApiError(f"Could not read species names from iNaturalist: {exc}") from exc


def current_species_names(taxon_ids):
    """What iNaturalist calls these species now, and the subspecies it names under them.

    Returns ``({taxon ID: English name}, {taxon ID: [subspecies names]})``. The
    subspecies include varieties and forms, by scientific and English name. A
    species without an English name is left out of the first. Only taxon IDs
    are sent. Raises ``InatApiError`` instead of returning part of the
    subspecies: a caller would take a missing one for another name of the species.
    """
    names, subspecies = {}, {}
    ids = list(dict.fromkeys(taxon_ids))
    for start in range(0, len(ids), TAXA_PER_REQUEST):
        batch = ids[start:start + TAXA_PER_REQUEST]
        joined = ",".join(map(str, batch))
        names.update((taxon, name) for taxon, _, name, _ in _taxa_page(f"taxa/{joined}") if name)
        for page in range(1, SUBSPECIES_PAGES + 1):
            rows = _taxa_page("taxa", taxon_id=joined, rank=BELOW_SPECIES, per_page=200, page=page)
            for _, scientific, name, ancestors in rows:
                for species in set(batch).intersection(ancestors):
                    subspecies.setdefault(species, []).extend(filter(None, (scientific, name)))
            if len(rows) < 200:
                break
        else:
            raise InatApiError("iNaturalist lists too many subspecies to read them all.")
    return names, subspecies
