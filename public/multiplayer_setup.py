# Sets up the server that plays YOUR online leagues, in your own Google account.
#
# The game itself is only a web page: nobody else keeps or runs your leagues.
# Run from Google's Cloud Shell (https://shell.cloud.google.com), signed in as
# you, this makes one new project of your own and, in it, a small database,
# sign-in without accounts for the people in your leagues, the rules that keep
# everybody else out, and a server that is only up while there is something to
# play. The server is why Google wants a card. A league normally stays within
# what Google gives everybody for free each month, and Google writes you an email
# should it cost anything. There is never more than one server, it shuts itself
# for some hours before it has cost $5 in a month, and Google shuts it for the
# rest of the month should that ever fail.
#
# Run again, it carries on with the same project and puts the newest of it all
# on. To undo it all, delete the project:
# https://console.cloud.google.com/cloud-resource-manager

import json
import math
import os
import random
import secrets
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



# Where it all is: near the person who makes it. The game says where that is, or
# else it's where Google put the computer this runs on.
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
        "europe": "europe-west1",
        "africa": "europe-west1",
        "me": "europe-west1",
        "asia": "asia-southeast1",
        "australia": "australia-southeast1",
    }.get(area, "us-central1")


PLACE = sys.argv[2] if len(sys.argv) > 2 else nearby()

LABEL = "bbgm-leagues"
ACTIVATED = "bbgm-activated"
NAME = "Basketball GM leagues"

FIREBASE = "https://firebase.googleapis.com"
RULES = "https://firebaserules.googleapis.com/v1"
IDENTITY = "https://identitytoolkit.googleapis.com"
DOCUMENTS = "https://firestore.googleapis.com/v1"
PROJECTS = "https://cloudresourcemanager.googleapis.com/v3"
RUN = "https://run.googleapis.com/v2"
BILLING = "https://cloudbilling.googleapis.com/v1"
BUDGETS = "https://billingbudgets.googleapis.com/v1"
# Cloud Run, as Google's bills know it.
CLOUD_RUN = "services/152E-C115-5142"

# What the server runs on: Node, as its makers put it out. (What it runs there
# it gets from the game's site by itself, now and with each update.)
IMAGES = ("docker.io/library/node:24-slim", "mirror.gcr.io/library/node:24-slim")
BUDGET = 5
# What the server itself keeps to, in dollars a month (server/spending.ts), and
# where Google stops it, whatever it does itself. (Google's own count has no
# free part in it, so it stops well before that much is on the card.)
LIMIT = float(os.environ.get("BBGM_LIMIT", "5"))
GOOGLES_LIMIT = 7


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


def typed(prompt):
    print(prompt, end="", flush=True)
    with open("/dev/tty") as keyboard:
        return keyboard.readline().strip()


def wait_for_enter(text):
    say()
    say(text)
    typed("Then press Enter here. ")


def from_site(path):
    try:
        with urllib.request.urlopen(f"{SITE}/{path}", timeout=60) as answer:
            return answer.read().decode()
    except OSError as error:
        raise Refused(0, f"{path}: {error}") from None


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


def finished(operation, project, api=f"{FIREBASE}/v1beta1"):
    while not operation.get("done"):
        time.sleep(2)
        operation = google("GET", f"{api}/{operation['name']}", project)
    if "error" in operation:
        raise Refused(operation["error"].get("code"), json.dumps(operation["error"]))
    return operation.get("response", {})


def find_project():
    # (A project that is there already, for trying this file out.)
    given = os.environ.get("BBGM_PROJECT")
    if given:
        return given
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


def number_of(project):
    return gcloud("projects", "describe", project, "--format=value(projectNumber)")


# Dollars in the money the card is billed in, in whole ones.
def in_your_money(project, account, dollars):
    currency = google("GET", f"{BILLING}/billingAccounts/{account}", project).get(
        "currencyCode", "USD"
    )
    if currency == "USD":
        return dollars, currency
    prices = google(
        "GET",
        f"{BILLING}/{CLOUD_RUN}/skus?currencyCode={currency}&pageSize=1",
        project,
    )
    try:
        rate = prices["skus"][0]["pricingInfo"][0]["currencyConversionRate"]
    except (KeyError, IndexError):
        raise Refused(0, f"No prices in {currency}") from None
    return math.ceil(dollars * rate), currency


# The card, which is in what Google calls a billing account.
def add_billing(project):
    def there():
        return (
            gcloud(
                "billing",
                "projects",
                "describe",
                project,
                f"--billing-project={project}",
                "--format=value(billingEnabled)",
            )
            == "True"
        )

    gcloud(
        "services",
        "enable",
        "cloudbilling.googleapis.com",
        "billingbudgets.googleapis.com",
        f"--project={project}",
    )
    if patiently(there):
        return
    while True:
        found = gcloud(
            "billing",
            "accounts",
            "list",
            "--filter=open=true",
            "--format=value(name.basename(),displayName)",
            f"--billing-project={project}",
        )
        accounts = [line.split("\t") for line in found.splitlines()]
        if accounts:
            break
        wait_for_enter(
            "Google wants a card for the server. Open this and add one:\n"
            "https://console.cloud.google.com/billing/create"
        )
    account = accounts[0][0]
    if len(accounts) > 1:
        say()
        say("Which card should it be on?")
        for number, (_, *name) in enumerate(accounts, 1):
            say(f"  {number}. {''.join(name)}")
        while True:
            answer = typed("Type its number and press Enter: ")
            if answer.isdigit() and 1 <= int(answer) <= len(accounts):
                account = accounts[int(answer) - 1][0]
                break
    say("Putting the project on your card")
    patiently(
        lambda: gcloud(
            "billing",
            "projects",
            "link",
            project,
            f"--billing-account={account}",
            f"--billing-project={project}",
        ),
        tries=4,
    )
    number = number_of(project)
    try:
        amount, _ = patiently(lambda: in_your_money(project, account, BUDGET))
        # (A project just made takes a while to let its owner in.)
        patiently(
            lambda: gcloud(
                "billing",
                "budgets",
                "create",
                f"--billing-account={account}",
                f"--display-name={NAME}",
                f"--budget-amount={amount}",
                f"--threshold-rule=percent={1 / BUDGET}",
                "--threshold-rule=percent=1.0",
                f"--filter-projects=projects/{number}",
                f"--billing-project={project}",
            ),
            tries=6,
            seconds=15,
        )
        say(f"Google emails you if it ever costs $1, and again at ${BUDGET}.")
    except Refused:
        say(
            "(Google didn't take the request to email you if it ever costs\n"
            "anything. You can ask for that yourself:\n"
            "https://console.cloud.google.com/billing/budgets)"
        )


def billed_to(project):
    return gcloud(
        "billing",
        "projects",
        "describe",
        project,
        f"--billing-project={project}",
        "--format=value(billingAccountName.basename())",
    )


# A new Google account is on a free trial, and Google stops all of it after 90
# days unless its owner presses Activate. Only they can, and nothing Google
# answers here says whether they have: so they say so, once for each card.
def end_trial(project):
    # (Not when trying this file out: nobody is there to answer.)
    if os.environ.get("BBGM_PROJECT"):
        return
    account = billed_to(project)
    labels = json.loads(
        gcloud("projects", "describe", project, "--format=json(labels)")
    ).get("labels", {})
    if labels.get(ACTIVATED) == account.lower():
        return
    say()
    say("Google starts new accounts on a free trial, and stops the server when it")
    say("ends after 90 days. So that yours stays, open this and press Activate:")
    say(f"https://console.cloud.google.com/billing/{account}")
    say("(No Activate button there? Then you're not on a trial.)")
    say("You keep the free credit. After it, your card pays for anything over what's")
    say("free each month.")
    while typed("Then type done and press Enter: ").lower() != "done":
        pass
    # (Without this it only asks again the next time.)
    try:
        gcloud(
            "services",
            "enable",
            "cloudresourcemanager.googleapis.com",
            f"--project={project}",
        )
        patiently(
            lambda: google(
                "PATCH",
                f"{PROJECTS}/projects/{project}?updateMask=labels",
                project,
                {"labels": {**labels, ACTIVATED: account.lower()}},
            ),
            tries=4,
        )
    except Refused:
        pass


# Google's own stop: over this much in a month, it takes no more calls for the
# server until the next.
def add_limit(project):
    name = f"{NAME}: the most the server may cost"
    try:
        account = billed_to(project)
        budgets = f"{BUDGETS}/billingAccounts/{account}/budgets"
        only = f"projects/{number_of(project)}"
        found = google("GET", f"{budgets}?scope={only}", project).get("budgets", [])
        if any("spendCap" in budget for budget in found):
            return
        amount, currency = in_your_money(project, account, GOOGLES_LIMIT)
        patiently(
            lambda: google(
                "POST",
                budgets,
                project,
                {
                    "displayName": name,
                    "budgetFilter": {
                        "projects": [only],
                        "services": [CLOUD_RUN],
                        "creditTypesTreatment": "EXCLUDE_ALL_CREDITS",
                        "calendarPeriod": "MONTH",
                    },
                    "amount": {
                        "specifiedAmount": {
                            "currencyCode": currency,
                            "units": str(amount),
                        }
                    },
                    "thresholdRules": [
                        {"thresholdPercent": part, "spendBasis": "CURRENT_SPEND"}
                        for part in (0.5, 0.8, 1.0)
                    ],
                    "notificationsRule": {"enableProjectLevelRecipients": True},
                    "spendCap": {"inputState": "CONFIGURED"},
                },
            ),
            tries=4,
        )
        say(f"Google stops the server if it ever gets to ${GOOGLES_LIMIT} in a month.")
    except Refused as error:
        say(f"(Google didn't take a limit for the server: {error}")
        say(f"The server still keeps to ${LIMIT:g} a month by itself.)")


def add_firebase(project):
    say("Adding Firebase to it")
    gcloud(
        "services",
        "enable",
        "cloudresourcemanager.googleapis.com",
        "cloudtasks.googleapis.com",
        "firebase.googleapis.com",
        "firebaserules.googleapis.com",
        "firestore.googleapis.com",
        "iam.googleapis.com",
        "identitytoolkit.googleapis.com",
        "monitoring.googleapis.com",
        "run.googleapis.com",
        "storage.googleapis.com",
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


# Where it is, which is where the rest goes too.
def add_database(project):
    say("Making the database")

    def place():
        return gcloud(
            "firestore",
            "databases",
            "describe",
            "--database=(default)",
            "--format=value(locationId)",
            f"--project={project}",
        )

    try:
        found = place()
        # (Two of them are over several of Google's places.)
        return {"nam5": "us-central1", "eur3": "europe-west1"}.get(found, found)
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
    return PLACE


# What has been played goes from the database by itself after some days.
def clear_up(project):
    for group in ("control", "orders"):
        patiently(
            lambda: gcloud(
                "firestore",
                "fields",
                "ttls",
                "update",
                "ttlAt",
                f"--collection-group={group}",
                "--enable-ttl",
                "--async",
                f"--project={project}",
            ),
            tries=6,
        )


def publish_rules(project):
    say("Putting its rules on")
    rules = from_site("league-server/firestore.rules")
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


# (What is there from an earlier time is left as it is.)
def make(there, make_it):
    try:
        gcloud(*there)
    except Refused:
        patiently(lambda: gcloud(*make_it), tries=6)


# The key it was given before is kept: it is part of the name you know it by.
# (No letters and numbers that look alike: it gets typed on phones.)
def find_key(project, place):
    services = google(
        "GET", f"{RUN}/projects/{project}/locations/{place}/services", project
    ).get("services", [])
    for service in services:
        for container in service["template"]["containers"]:
            for variable in container.get("env", []):
                if variable["name"] == "OWNER_KEY" and variable.get("value"):
                    return variable["value"]
    letters = "abcdefghjkmnpqrstuvwxyz23456789"
    return "".join(secrets.choice(letters) for _ in range(8))


def add_server(project, place):
    # (Another name than the sport's, for trying one out beside it.)
    sport = (
        os.environ.get("BBGM_SPORT")
        or json.loads(from_site("league-server/latest.json"))["sport"]
    )
    code = from_site("league-server/start.mjs")
    name = f"{sport}-server"
    bucket = f"{project}-{sport}"
    queue = f"{sport}-wakes"
    runner = f"league-server@{project}.iam.gserviceaccount.com"
    url = f"https://{name}-{number_of(project)}.{place}.run.app"

    say("Making room for full copies of your leagues")
    make(
        ("storage", "buckets", "describe", f"gs://{bucket}"),
        (
            "storage",
            "buckets",
            "create",
            f"gs://{bucket}",
            f"--location={place}",
            "--uniform-bucket-level-access",
            "--public-access-prevention",
            f"--project={project}",
        ),
    )
    # (Google keeps what is deleted another week otherwise, and charges for it.)
    patiently(
        lambda: gcloud(
            "storage", "buckets", "update", f"gs://{bucket}", "--clear-soft-delete"
        )
    )
    say("Making its alarm clock")
    here = (queue, f"--location={place}", f"--project={project}")
    make(
        ("tasks", "queues", "describe", *here),
        (
            "tasks",
            "queues",
            "create",
            *here,
            "--max-attempts=-1",
            "--min-backoff=1s",
            "--max-backoff=300s",
        ),
    )
    say("Letting the server at these, and at nothing else")
    make(
        ("iam", "service-accounts", "describe", runner, f"--project={project}"),
        (
            "iam",
            "service-accounts",
            "create",
            "league-server",
            f"--display-name={NAME}",
            f"--project={project}",
        ),
    )
    member = f"--member=serviceAccount:{runner}"
    for role in (
        "roles/datastore.user",
        "roles/cloudtasks.enqueuer",
        "roles/firebaserules.admin",
        # (What Google counts of what the project uses.)
        "roles/monitoring.viewer",
    ):
        patiently(
            lambda: gcloud(
                "projects",
                "add-iam-policy-binding",
                project,
                member,
                f"--role={role}",
                "--condition=None",
            )
        )
    patiently(
        lambda: gcloud(
            "storage",
            "buckets",
            "add-iam-policy-binding",
            f"gs://{bucket}",
            member,
            "--role=roles/storage.objectAdmin",
        )
    )
    # (Its own wake-ups come signed as itself.)
    patiently(
        lambda: gcloud(
            "iam",
            "service-accounts",
            "add-iam-policy-binding",
            runner,
            member,
            "--role=roles/iam.serviceAccountUser",
            f"--project={project}",
        )
    )

    say("Putting the server on")
    key = patiently(lambda: find_key(project, place))
    service = f"projects/{project}/locations/{place}/services/{name}"

    def deploy(image):
        body = {
            "template": {
                "serviceAccount": runner,
                "timeout": "1800s",
                "maxInstanceRequestConcurrency": 80,
                # (Never more than one, so that nothing gone wrong can run up a
                # bill.)
                "scaling": {"minInstanceCount": 0, "maxInstanceCount": 1},
                "containers": [
                    {
                        "image": image,
                        "command": ["node"],
                        "args": [
                            "--max-old-space-size=3072",
                            "--input-type=module",
                            "-e",
                            code,
                        ],
                        "env": [
                            {"name": variable, "value": value}
                            for variable, value in {
                                "GOOGLE_CLOUD_PROJECT": project,
                                "COPIES_BUCKET": bucket,
                                "QUEUE_LOCATION": place,
                                "QUEUE_NAME": queue,
                                "WAKE_URL": url,
                                "SERVICE_ACCOUNT": runner,
                                "GAME_SITE": SITE,
                                "OWNER_KEY": key,
                                "COST_LIMIT": f"{LIMIT:g}",
                                "COST_SINCE": time.strftime(
                                    "%Y-%m-%dT%H:%M:%SZ", time.gmtime()
                                ),
                            }.items()
                        ],
                        "resources": {
                            "limits": {"cpu": "1", "memory": "4Gi"},
                            "cpuIdle": True,
                            "startupCpuBoost": True,
                        },
                    }
                ],
            }
        }
        finished(
            google("PATCH", f"{RUN}/{service}?allowMissing=true", project, body),
            project,
            RUN,
        )

    def deploy_any():
        for image in IMAGES:
            try:
                return deploy(image)
            except Refused as error:
                last = error
        raise last

    patiently(deploy_any, tries=4, seconds=15)
    # (Open to the web: it checks who calls by itself, server/callers.ts. And it
    # can shut that door, server/keeper.ts.)
    patiently(
        lambda: google(
            "POST",
            f"{RUN}/{service}:setIamPolicy",
            project,
            {
                "policy": {
                    "bindings": [
                        {"role": "roles/run.invoker", "members": ["allUsers"]},
                        {
                            "role": "roles/run.admin",
                            "members": [f"serviceAccount:{runner}"],
                        },
                    ]
                }
            },
        )
    )
    # (Google turns everybody away from one just made for its first minutes.
    # And it isn't ready until it can tell what it costs.)
    def ready():
        if not ask("POST", f"{url}/key", {"key": key}).get("counted"):
            raise Refused(0, "The server can't see what it costs yet")

    patiently(ready, tries=60, seconds=5)
    return sport, url, key


# What the game needs to find it all from the project's name, for a phone, where
# nothing can be copied out of here. (None of it is a secret: every league mate's
# game gets the same. The rules let anybody read this page, and only you write it.)
def leave_a_note(project, config, sport, url):
    page = f"{DOCUMENTS}/projects/{project}/databases/(default)/documents/game/app"
    fields = {
        "apiKey": config["apiKey"],
        "appId": config["appId"],
        f"{sport}Server": url,
    }
    only = "&".join(f"updateMask.fieldPaths={field}" for field in fields)
    body = {"fields": {key: {"stringValue": value} for key, value in fields.items()}}
    patiently(lambda: google("PATCH", f"{page}?{only}", project, body))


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
        add_billing(project)
        end_trial(project)
        add_limit(project)
        add_firebase(project)
        place = add_database(project)
        publish_rules(project)
        config = add_web_app(project)
        try_it(project, turn_on_sign_in(project, config))
        clear_up(project)
        sport, url, key = add_server(project, place)
        leave_a_note(project, config, sport, url)
    except Refused as error:
        stop(
            f"That didn't work. Google said:\n\n{error}\n\n"
            "Run the same line again: it carries on where it stopped."
        )

    say()
    say("All done. Your server is ready. Its name is:")
    say()
    say(f"    {project}-{key}")
    say()
    say("Go back to the game and type that name, or open this link:")
    say()
    say(f"    {GAME}/multiplayer_setup#{project}-{key}")
    say()


main()
