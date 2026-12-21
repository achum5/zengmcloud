// THE PAGE'S BEAT ON A READY-UP STEP THIS DEVICE IS RUNNING.
//
// A step with the smart CPU on can hold the game's worker for a minute or
// more without a single pause (its front offices think a whole free agency
// day through in one go), so nothing the worker could send while it runs ever
// goes out. The page isn't held: it beats for the worker. It writes the step's
// beat into the room's claim every few seconds over Firestore's plain HTTPS
// API, and a device whose beat stops - put away, closed, gone - has its step
// taken over by another in about a minute (worker/core/sync/claimBeat.ts),
// instead of the room waiting out the claim's whole lease.
//
// The page is handed everything it needs when the step starts (the worker
// can't be asked again until the step ends): where the claim is, the
// signed-in user's token, and the beat to write. The room's rules let only the
// claim's own holder write to it, so a beat that lands after another device
// took the step over is refused, and the page stops.

export type ClaimBeatTarget = {
	projectId: string;
	// From the database root: ["leagues", code, "control", "draftAdvance"].
	path: string[];
	token: string;
};

export type StepBeatStart = ClaimBeatTarget & {
	// The step: its stage, its number and the run holding it.
	draftKey: string;
	run: string;
	pick: number;
	// Never beats past this (ms since the epoch): the claim's lease, after
	// which the step can be taken over whatever the beat says.
	until: number;
};

// How often the page beats. Well inside HOLDER_QUIET_MS, even for a tab whose
// timers the browser runs once a minute.
export const STEP_BEAT_MS = 10_000;

export type BeatRequest = {
	url: string;
	init: {
		method: string;
		headers: Record<string, string>;
		body?: string;
	};
};

const docUrl = (start: StepBeatStart) =>
	`https://firestore.googleapis.com/v1/projects/${encodeURIComponent(
		start.projectId,
	)}/databases/(default)/documents/${start.path
		.map(encodeURIComponent)
		.join("/")}`;

// The request that writes beat `n`: only the beat field, and only onto the
// claim exactly as this page last saw it (`updateTime`, from its last beat or
// read). Anything else written to the claim since - a takeover, even by the
// same user on another device, or the step settled - fails the write, so a
// late beat never lands on a claim that isn't this step's. With no
// `updateTime` yet, only on a claim that is there (a deleted room is not made
// again by a late beat).
export const stepBeatRequest = (
	start: StepBeatStart,
	n: number,
	updateTime: string | undefined,
): BeatRequest => {
	const precondition =
		updateTime === undefined
			? "currentDocument.exists=true"
			: `currentDocument.updateTime=${encodeURIComponent(updateTime)}`;
	return {
		url: `${docUrl(start)}?updateMask.fieldPaths=beat&${precondition}`,
		init: {
			method: "PATCH",
			headers: {
				Authorization: `Bearer ${start.token}`,
				"Content-Type": "application/json",
			},
			body: JSON.stringify({
				fields: {
					beat: {
						mapValue: {
							fields: {
								run: { stringValue: start.run },
								pick: { integerValue: String(start.pick) },
								n: { integerValue: String(n) },
							},
						},
					},
				},
			}),
		},
	};
};

// The claim as it is now, when a beat's write was turned down because the
// claim changed: whether it is still this step's decides between beating on
// and stopping.
export const stepClaimReadRequest = (start: StepBeatStart): BeatRequest => ({
	url: docUrl(start),
	init: {
		method: "GET",
		headers: { Authorization: `Bearer ${start.token}` },
	},
});

// A claim document as Firestore's HTTPS API returns it: its updateTime when it
// is still this step's open claim (held by this run, for this step, neither
// done nor handed back), undefined otherwise.
export const stepClaimStillOurs = (
	doc: unknown,
	start: StepBeatStart,
): string | undefined => {
	const { fields, updateTime } = (doc ?? {}) as {
		fields?: Record<
			string,
			{
				stringValue?: string;
				integerValue?: string;
				doubleValue?: number;
				booleanValue?: boolean;
			}
		>;
		updateTime?: string;
	};
	if (!fields || typeof updateTime !== "string") {
		return undefined;
	}
	const pick = fields.pick?.integerValue ?? fields.pick?.doubleValue;
	const ours =
		fields.draftKey?.stringValue === start.draftKey &&
		fields.holderRun?.stringValue === start.run &&
		pick !== undefined &&
		Number(pick) === start.pick &&
		fields.completed?.booleanValue !== true &&
		fields.released?.booleanValue !== true;
	return ours ? updateTime : undefined;
};
