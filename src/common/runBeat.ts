import type { BeatRequest } from "./stepBeat.ts";

// THE PAGE SAYING THIS COPY OF THE GAME IS STILL HERE, while it holds games of
// a shared league's day (worker/core/sync/simDayFence.ts).
//
// A game is claimed before it is simmed, so that no two devices sim the same
// one. A phone put away, closed or crashed right after its claim says nothing
// more, and a claim that only its own time could end kept that game from
// everybody else for ten minutes when it was the night's last (Alex,
// 2026-12-29). So a claim lasts only as long as its device is there: the claim
// itself is the first word of it, this page's beat every few seconds the next
// ones, and once nothing has been heard for HOLDER_QUIET_MS
// (advanceClaimPolicy.ts) its games are anybody's (simDayClaimPolicy.ts).
//
// The page beats, not the worker: a day's end with the smart CPU on can hold
// the worker for minutes without a pause (as stepBeat.ts). Each beat is one
// field of the room's `runBeats` document, by run of the app, stamped by the
// server's own clock.

export type RunBeatTarget = {
	projectId: string;
	// From the database root: ["leagues", code, "control", "runBeats"].
	path: string[];
	token: string;
	// Whose token it is: the rules want every write stamped with it.
	uid: string;
};

export type RunBeatStart = RunBeatTarget & {
	run: string;
	// Never beats past this (ms since the epoch, by this device's clock) unless
	// told to go on: the longest a claim made now can last.
	until: number;
};

export const RUN_BEAT_MS = 10_000;

// (Only into a document that is there: a claim made it, and a late beat never
// makes a deleted room's again.)
export const runBeatRequest = ({
	projectId,
	path,
	token,
	uid,
	run,
}: RunBeatStart): BeatRequest => {
	const documents = `projects/${projectId}/databases/(default)/documents`;
	return {
		url: `https://firestore.googleapis.com/v1/${documents}:commit`,
		init: {
			method: "POST",
			headers: {
				Authorization: `Bearer ${token}`,
				"Content-Type": "application/json",
			},
			body: JSON.stringify({
				writes: [
					{
						update: {
							name: `${documents}/${path.join("/")}`,
							fields: { holderId: { stringValue: uid } },
						},
						updateMask: { fieldPaths: ["holderId"] },
						updateTransforms: [
							{
								fieldPath: `beats.\`${run}\`.at`,
								setToServerValue: "REQUEST_TIME",
							},
						],
						currentDocument: { exists: true },
					},
				],
			}),
		},
	};
};
