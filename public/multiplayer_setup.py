# Sets up the place where YOUR online leagues meet, in your own Google account.
#
# The game itself is only a web page: nobody else stores your leagues. Run from
# Google's Cloud Shell (https://shell.cloud.google.com), signed in as you, this
# makes one new free project of your own and, in it, a small database, sign-in
# without accounts for the people in your leagues, and the rules that keep
# everybody else out (firestore.rules, next to this file). No card, no bill:
# the project is on Google's free plan and has nowhere to send one.
#
# Run again, it carries on with the same project and puts the newest rules on.
# To undo it all, delete the project:
# https://console.cloud.google.com/cloud-resource-manager

import json
import random
import string
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

SITE = sys.argv[1].rstrip("/")
# Where to come back to (the game's own page, when this file came from elsewhere).
GAME = sys.argv[3].rstrip("/") if len(sys.argv) > 3 else SITE



# Where the database is kept: near the person who makes it. The game says where
# that is, or else it's where Google put the computer this runs on.
def nearby():
    try:
        request = urllib.request.Request(
            "http://metadata.google.internal/computeMetadata/v1/instance/zone",
            headers={"Metadata-Flavor": "Google"},
        )
        with urllib.request.urlopen(request, timeout=3) as answer:
            area = answer.read().decode().split("/")[-1].split("-")[0]
    except OSError:
        area = ""
    return {
        "europe": "eur3",
        "africa": "eur3",
        "me": "eur3",
        "asia": "asia-southeast1",
        "australia": "australia-southeast1",
    }.get(area, "nam5")


PLACE = sys.argv[2] if len(sys.argv) > 2 else nearby()

LABEL = "bbgm-leagues"
NAME = "Basketball GM leagues"

FIREBASE = "https://firebase.googleapis.com"
RULES = "https://firebaserules.googleapis.com/v1"
IDENTITY = "https://identitytoolkit.googleapis.com"
DOCUMENTS = "https://firestore.googleapis.com/v1"


class Refused(Exception):
    def __init__(self, status, text):
        super().__init__(f"{status} {text}")
        self.status = status
        self.text = text


def say(text=""):
    print(text, flush=True)


def stop(text):
    say()
    say(text)
    sys.exit(1)


def wait_for_enter(text):
    say()
    say(text)
    print("Then press Enter here. ", end="", flush=True)
    with open("/dev/tty") as keyboard:
        keyboard.readline()


def gcloud(*args):
    done = subprocess.run(
        ["gcloud", *args, "--quiet"], capture_output=True, text=True
    )
    if done.returncode != 0:
        raise Refused(done.returncode, done.stderr.strip())
    return done.stdout.strip()


def ask(method, url, body=None, headers=None):
    request = urllib.request.Request(
        url,
        method=method,
        data=None if body is None else json.dumps(body).encode(),
        headers={"Content-Type": "application/json", **(headers or {})},
    )
    try:
        with urllib.request.urlopen(request, timeout=60) as answer:
            text = answer.read().decode()
    except urllib.error.HTTPError as error:
        raise Refused(error.code, error.read().decode()) from None
    except urllib.error.URLError as error:
        raise Refused(0, str(error.reason)) from None
    return json.loads(text) if text else {}


# As the person who runs this, about their own project.
def google(method, url, project=None, body=None):
    headers = {"Authorization": f"Bearer {gcloud('auth', 'print-access-token')}"}
    if project is not None:
        headers["x-goog-user-project"] = project
    return ask(method, url, body, headers)


# (What was just made can take a minute to be there for the next step.)
def patiently(action, tries=12, seconds=8):
    for left in range(tries - 1, -1, -1):
        try:
            return action()
        except Refused as error:
            if left == 0:
                raise
            last = error
        print(".", end="", flush=True)
        time.sleep(seconds)
    raise last


def finished(operation, project):
    while not operation.get("done"):
        time.sleep(2)
        operation = google("GET", f"{FIREBASE}/v1beta1/{operation['name']}", project)
    if "error" in operation:
        raise Refused(operation["error"].get("code"), json.dumps(operation["error"]))
    return operation.get("response", {})


def find_project():
    found = gcloud(
        "projects",
        "list",
        f"--filter=labels.{LABEL}=yes AND lifecycleState=ACTIVE",
        "--format=value(projectId)",
        "--limit=1",
    )
    if found:
        say(f"Carrying on with your project {found}")
        return found

    letters = string.ascii_lowercase + string.digits
    project = "bbgm-" + "".join(random.choice(letters) for _ in range(10))
    say(f"Making your project, {project}")
    while True:
        try:
            gcloud(
                "projects",
                "create",
                project,
                f"--name={NAME}",
                f"--labels={LABEL}=yes",
            )
            return project
        except Refused as error:
            if "terms of service" not in error.text.lower():
                raise
        wait_for_enter(
            "Google wants you to agree to its terms first. Open this and agree:\n"
            "https://console.cloud.google.com"
        )


def add_firebase(project):
    say("Adding Firebase to it")
    gcloud(
        "services",
        "enable",
        "cloudresourcemanager.googleapis.com",
        "firebase.googleapis.com",
        "firebaserules.googleapis.com",
        "firestore.googleapis.com",
        "identitytoolkit.googleapis.com",
        f"--project={project}",
    )

    def there():
        return google("GET", f"{FIREBASE}/v1beta1/projects/{project}", project)

    try:
        there()
        return
    except Refused:
        pass
    # (A project just made refuses for a moment, too.)
    for _ in range(12):
        try:
            google(
                "POST", f"{FIREBASE}/v1beta1/projects/{project}:addFirebase", project, {}
            )
            break
        except Refused as error:
            if error.status == 409:
                break
            if "tos not accepted" in error.text.lower():
                wait_for_enter(
                    "Firebase wants you to agree to its terms first. Open this and agree:\n"
                    "https://console.firebase.google.com/?forceCheckTos=true"
                )
                continue
        print(".", end="", flush=True)
        time.sleep(8)
    patiently(there)


def add_database(project):
    say("Making the database")
    try:
        gcloud(
            "firestore", "databases", "describe", "--database=(default)", f"--project={project}"
        )
        return
    except Refused:
        pass
    patiently(
        lambda: gcloud(
            "firestore",
            "databases",
            "create",
            "--database=(default)",
            f"--location={PLACE}",
            "--type=firestore-native",
            f"--project={project}",
        ),
        tries=6,
    )


def publish_rules(project):
    say("Putting its rules on")
    with urllib.request.urlopen(f"{SITE}/firestore.rules", timeout=60) as answer:
        rules = answer.read().decode()
    ruleset = patiently(
        lambda: google(
            "POST",
            f"{RULES}/projects/{project}/rulesets",
            project,
            {"source": {"files": [{"name": "firestore.rules", "content": rules}]}},
        )
    )["name"]
    name = f"projects/{project}/releases/cloud.firestore"
    release = {"name": name, "rulesetName": ruleset}
    try:
        google("PATCH", f"{RULES}/{name}", project, {"release": release})
    except Refused as error:
        if error.status != 404:
            raise
        google("POST", f"{RULES}/projects/{project}/releases", project, release)


def add_web_app(project):
    say("Making its key for the game")
    apps = f"{FIREBASE}/v1beta1/projects/{project}/webApps"
    found = google("GET", apps, project).get("apps", [])
    app = (
        found[0]["appId"]
        if found
        else finished(
            google("POST", apps, project, {"displayName": NAME}), project
        )["appId"]
    )

    def config():
        there = google("GET", f"{apps}/{app}/config", project)
        if not there.get("apiKey"):
            raise Refused(404, "No key yet")
        return there

    there = patiently(config)
    return {
        "apiKey": there["apiKey"],
        "authDomain": there.get("authDomain") or f"{project}.firebaseapp.com",
        "projectId": project,
        "storageBucket": there.get("storageBucket")
        or f"{project}.firebasestorage.app",
        "messagingSenderId": there.get("messagingSenderId") or app.split(":")[1],
        "appId": app,
    }


# A device signing in the way the game's do.
def sign_in(config):
    return ask(
        "POST",
        f"{IDENTITY}/v1/accounts:signUp?key={config['apiKey']}",
        {"returnSecureToken": True},
    )


def turn_on_sign_in(project, config):
    say("Letting league mates in without an account")
    try:
        return sign_in(config)
    except Refused:
        pass
    try:
        finished(
            google(
                "POST",
                f"{FIREBASE}/v1alpha/firebase:provisionFirebaseApp",
                project,
                {
                    "appNamespace": config["appId"],
                    "parent": f"projects/{project}",
                    "webInput": {},
                    "firebaseAuthInput": {
                        "anonymousAuthProviderMode": "PROVIDER_ENABLED"
                    },
                },
            ),
            project,
        )
        return patiently(lambda: sign_in(config))
    except Refused as error:
        say()
        say(f"(Google said: {error})")
    while True:
        wait_for_enter(
            "This one has to be done by hand. Open this, press Get started,\n"
            "choose Anonymous, turn it on and save:\n"
            f"https://console.firebase.google.com/project/{project}/authentication/providers"
        )
        try:
            return sign_in(config)
        except Refused as error:
            say(f"Not on yet ({error})")


# What a league does all day: write something, read it back.
def try_it(project, device):
    say("Trying it out")
    me = device["localId"]
    page = (
        f"{DOCUMENTS}/projects/{project}/databases/(default)/documents"
        f"/leagues/_setup/control/{urllib.parse.quote(me)}"
    )
    headers = {"Authorization": f"Bearer {device['idToken']}"}
    patiently(
        lambda: ask(
            "PATCH", page, {"fields": {"holderId": {"stringValue": me}}}, headers
        )
    )
    ask("GET", page, None, headers)
    ask("DELETE", page, None, headers)


# What the game needs to find the project from its name alone, for a phone, where
# nothing can be copied out of here. (None of it is a secret: every league mate's
# game gets the same. The rules let anybody read this page, and only you write it.)
def leave_a_note(project, config):
    page = f"{DOCUMENTS}/projects/{project}/databases/(default)/documents/game/app"
    fields = {key: {"stringValue": config[key]} for key in ("apiKey", "appId")}
    patiently(lambda: google("PATCH", page, project, {"fields": fields}))


def main():
    try:
        account = gcloud("config", "get-value", "account")
    except (Refused, FileNotFoundError):
        account = ""
    if not account or account == "(unset)":
        stop(
            "You're not signed in to Google here. Run this in\n"
            "https://shell.cloud.google.com and press Authorize when it asks."
        )

    try:
        project = find_project()
        add_firebase(project)
        add_database(project)
        publish_rules(project)
        config = add_web_app(project)
        try_it(project, turn_on_sign_in(project, config))
        leave_a_note(project, config)
    except Refused as error:
        stop(
            f"That didn't work. Google said:\n\n{error}\n\n"
            "Run the same line again: it carries on where it stopped."
        )

    parts = [config[key] for key in ("projectId", "apiKey", "appId")]
    say()
    say("All done. Your online storage is ready. Its name is:")
    say()
    say(f"    {project}")
    say()
    say("Go back to the game and type that name, or open this link:")
    say()
    say(f"    {GAME}/multiplayer_setup#{'~'.join(parts)}")
    say()


main()
