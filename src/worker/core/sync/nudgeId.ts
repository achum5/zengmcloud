import { g } from "../../util/index.ts";

// The stage of the season the league is at, as the ready-ups are for it.
export const stageKeyNow = (): string => `${g.get("season")}-${g.get("phase")}`;

// The state a nudge is about, as the id its notification doc is written under
// (see draftReady.ts). A ready taken back by a trade is a new state - the
// league's trade mark is in it - so the holdout hears about it even when the
// same team was nudged for the same step before.
export const nudgeId = (
	kind: "holdout" | "clock" | "away",
	stageKey: string,
	step: number,
	tid: number,
	tradeMark = "",
): string =>
	`phaseReady-${kind}-${stageKey}-${step}-${tid}${
		kind === "holdout" && tradeMark !== "" ? `-${tradeMark}` : ""
	}`;
