#!/usr/bin/env bash
# Makes a Google project for trying a league's server in (server/README.md),
# from Google's own Cloud Shell, signed in as whoever runs it:
#
#   bash <(curl -fsSL https://raw.githubusercontent.com/achum5/zengmcloud/<commit>/server/trial/setup.sh)
#
# It makes ONE new project and touches no other. In it:
# - billing is turned on, on the account's own card, with an email if the
#   project ever comes to $1, and again at $5;
# - Cloud Run, Firestore, Storage, Cloud Tasks and what they need are switched
#   on (nothing runs yet);
# - .github/workflows/server-trial.yml, on this repository's own branches, may
#   run that project. No key is made: GitHub vouches for the workflow each time.
#
# Run again, it carries on with the same project. Deleting the project ends it
# all: https://console.cloud.google.com/cloud-resource-manager
set -euo pipefail

REPOSITORY=achum5/zengmcloud
REPOSITORY_ID=1291236107
WORKFLOW=.github/workflows/server-trial.yml
LABEL=bbgm-room-trial

say() { printf '\n%s\n' "$*"; }
# (What was just made can take a minute to be there for the next step.)
patiently() {
	local tries=0
	until "$@"; do
		tries=$((tries + 1))
		if [ "$tries" -ge 8 ]; then
			say "That kept failing. Copy the last lines above to Claude."
			exit 1
		fi
		echo "Not ready yet, trying again in 15 seconds..."
		sleep 15
	done
}

ACCOUNT=$(gcloud config get-value account 2>/dev/null)
if [ -z "$ACCOUNT" ]; then
	say "Not signed in. Run this in https://shell.cloud.google.com and press Authorize."
	exit 1
fi

PROJECT=$(gcloud projects list --filter="labels.$LABEL=yes AND lifecycleState=ACTIVE" --format="value(projectId)" --limit=1)
if [ -z "$PROJECT" ]; then
	PROJECT="bbgm-trial-$(tr -dc 'a-z0-9' </dev/urandom | head -c 8 || true)"
	say "Making a new project, $PROJECT"
	gcloud projects create "$PROJECT" --name="BBGM room trial" --labels="$LABEL=yes" --quiet
else
	say "Carrying on with $PROJECT"
fi

if [ "$(gcloud billing projects describe "$PROJECT" --format="value(billingEnabled)" 2>/dev/null)" != "True" ]; then
	mapfile -t BILLING < <(gcloud billing accounts list --filter="open=true" --format="value(name.basename())")
	if [ "${#BILLING[@]}" -eq 0 ]; then
		say "There's no card on this Google account yet. Add one here, then run this again:"
		echo "https://console.cloud.google.com/billing/create"
		exit 1
	fi
	CHOICE=1
	if [ "${#BILLING[@]}" -gt 1 ]; then
		say "Which card should it go on?"
		gcloud billing accounts list --filter="open=true" --format="value(displayName)" | nl
		read -r -p "Number: " CHOICE </dev/tty
	fi
	say "Turning on billing"
	gcloud billing projects link "$PROJECT" --billing-account="${BILLING[$((CHOICE - 1))]}" --quiet
fi
BILLED_TO=$(gcloud billing projects describe "$PROJECT" --format="value(billingAccountName.basename())")
NUMBER=$(gcloud projects describe "$PROJECT" --format="value(projectNumber)")

say "Switching on what the server needs (a minute or two)"
patiently gcloud services enable --project="$PROJECT" --quiet \
	artifactregistry.googleapis.com billingbudgets.googleapis.com \
	cloudresourcemanager.googleapis.com cloudtasks.googleapis.com \
	firebase.googleapis.com firebaserules.googleapis.com \
	firestore.googleapis.com iam.googleapis.com \
	iamcredentials.googleapis.com identitytoolkit.googleapis.com \
	logging.googleapis.com monitoring.googleapis.com run.googleapis.com \
	serviceusage.googleapis.com storage.googleapis.com sts.googleapis.com

if [ -z "$(gcloud billing budgets list --billing-account="$BILLED_TO" --billing-project="$PROJECT" --filter="displayName='BBGM room trial'" --format="value(name)" 2>/dev/null)" ]; then
	# (A project just made takes a while to let its owner in.)
	for TRY in 1 2 3 4 5 6; do
		gcloud billing budgets create --billing-account="$BILLED_TO" --billing-project="$PROJECT" --quiet \
			--display-name="BBGM room trial" --budget-amount=5 --filter-projects="projects/$NUMBER" \
			--threshold-rule=percent=0.2 --threshold-rule=percent=1.0 >/dev/null 2>&1 && break
		[ "$TRY" = 6 ] && echo "(No spending email could be set up. Run this again in a few minutes for it.)"
		sleep 15
	done
fi

say "Letting $REPOSITORY's trial workflow run this project, and only this one"
DEPLOYER="deployer@$PROJECT.iam.gserviceaccount.com"
if ! gcloud iam service-accounts describe "$DEPLOYER" --project="$PROJECT" >/dev/null 2>&1; then
	patiently gcloud iam service-accounts create deployer --project="$PROJECT" --display-name="GitHub, for the trial" --quiet
fi
patiently gcloud projects add-iam-policy-binding "$PROJECT" --member="serviceAccount:$DEPLOYER" --role=roles/owner --condition=None --quiet >/dev/null
if ! gcloud iam workload-identity-pools describe github --project="$PROJECT" --location=global >/dev/null 2>&1; then
	patiently gcloud iam workload-identity-pools create github --project="$PROJECT" --location=global --display-name="GitHub" --quiet
fi
if ! gcloud iam workload-identity-pools providers describe trial --project="$PROJECT" --location=global --workload-identity-pool=github >/dev/null 2>&1; then
	patiently gcloud iam workload-identity-pools providers create-oidc trial --project="$PROJECT" --location=global --workload-identity-pool=github --quiet \
		--issuer-uri="https://token.actions.githubusercontent.com" \
		--attribute-mapping="google.subject=assertion.sub,attribute.repository_id=assertion.repository_id" \
		--attribute-condition="assertion.repository_id == '$REPOSITORY_ID' && assertion.workflow_ref.startsWith('$REPOSITORY/$WORKFLOW@refs/heads/')"
fi
patiently gcloud iam service-accounts add-iam-policy-binding "$DEPLOYER" --project="$PROJECT" --quiet \
	--role=roles/iam.workloadIdentityUser \
	--member="principalSet://iam.googleapis.com/projects/$NUMBER/locations/global/workloadIdentityPools/github/attribute.repository_id/$REPOSITORY_ID" >/dev/null

say "Adding Firebase to it"
firebase_there() {
	curl -fsS -o /dev/null -H "Authorization: Bearer $(gcloud auth print-access-token)" -H "x-goog-user-project: $PROJECT" \
		"https://firebase.googleapis.com/v1beta1/projects/$PROJECT" 2>/dev/null
}
if ! firebase_there; then
	curl -sS -X POST -H "Authorization: Bearer $(gcloud auth print-access-token)" -H "x-goog-user-project: $PROJECT" \
		-H "Content-Type: application/json" -d '{}' \
		"https://firebase.googleapis.com/v1beta1/projects/$PROJECT:addFirebase"
	patiently firebase_there
fi

say "All done. Send Claude this line:"
echo
echo "    $PROJECT $NUMBER"
echo
