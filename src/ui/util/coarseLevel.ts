import {
	type CoarseRatingsLevel,
	type CoarseRules,
	coarseAtLevel,
	shownCoarseLevel,
	userExactTids,
} from "../../common/coarsenRating.ts";
import type { LocalStateUI } from "../../common/types.ts";
import { useLevelSide } from "../components/Controller/LevelSwitch.tsx";
import { local, useLocal } from "./local.ts";

// Which level(s) the league's coarse ratings cover ("both" without the
// college level).
export const getCoarseLevel = (): CoarseRatingsLevel => {
	const { collegeLevel, hideRatingsOnesDigitLevel } = local.getState();
	return shownCoarseLevel(collegeLevel, hideRatingsOnesDigitLevel);
};

export const useCoarseLevel = (): CoarseRatingsLevel => {
	const { collegeLevel, hideRatingsOnesDigitLevel } = useLocal([
		"collegeLevel",
		"hideRatingsOnesDigitLevel",
	]);
	return shownCoarseLevel(collegeLevel, hideRatingsOnesDigitLevel);
};

const RULES_KEYS = [
	"collegeLevel",
	"collegeUserSids",
	"hideRatingsOnesDigitAllUserTeams",
	"hideRatingsOnesDigitExceptProspects",
	"hideRatingsOnesDigitExceptUserTeam",
	"hideRatingsOnesDigitLevel",
	"hideRatingsOnesDigitUserTeamCloudOnly",
	"hideRatingsOnesDigitUserTeamToo",
	"mpPart",
	"mpSyncActive",
	"mpSyncReconnecting",
	"spectator",
	"userSid",
	"userTid",
	"userTids",
] as const;

// Who the coarse display spares on this device - the same rules the worker
// builds (worker/util/proCollege.ts coarseRules). Connected = the league is in
// its cloud room right now: the worker's engine is up (mpSyncActive), and not
// still on its way back in (mpSyncReconnecting).
const rulesFrom = (
	s: Pick<LocalStateUI, (typeof RULES_KEYS)[number]>,
): CoarseRules => ({
	exceptProspects: s.hideRatingsOnesDigitExceptProspects,
	level: shownCoarseLevel(s.collegeLevel, s.hideRatingsOnesDigitLevel),
	exactTids: userExactTids({
		exceptUserTeam: s.hideRatingsOnesDigitExceptUserTeam,
		allUserTeams: s.hideRatingsOnesDigitAllUserTeams,
		cloudOnly: s.hideRatingsOnesDigitUserTeamCloudOnly,
		connected: s.mpSyncActive && !s.mpSyncReconnecting,
		userTeamToo: s.hideRatingsOnesDigitUserTeamToo,
		// (An assistant GM sees what the GM does.)
		spectator: s.spectator && !s.mpPart?.team,
		userTid: s.userTid,
		userSid: s.userSid,
		userTids: s.userTids,
		collegeUserSids: s.collegeUserSids,
	}),
});

export const getCoarseRules = (): CoarseRules => rulesFrom(local.getState());

export const useCoarseRules = (): CoarseRules =>
	rulesFrom(useLocal([...RULES_KEYS]));

// Whether ratings are shown coarse on this page's side (pro or college) - for
// one team's players, `tid`, if this device's own team can be the exception.
export const useCoarseRatingsHere = (tid?: number): boolean => {
	const { hideRatingsOnesDigit } = useLocal(["hideRatingsOnesDigit"]);
	const rules = useCoarseRules();
	const side = useLevelSide();
	return (
		hideRatingsOnesDigit &&
		coarseAtLevel(rules.level, side ?? "pro") &&
		(tid === undefined || !rules.exactTids.includes(tid))
	);
};

// The switch that puts this device back on the tens digit, its own team
// included (for a screenshot): offered wherever "Your team exempt" would show it exact - the
// setting on, and the league connected if it waits for that. `exact` is what
// it shows now.
export const useUserTeamRatingsSwitch = (): {
	shown: boolean;
	exact: boolean;
} => {
	const s = useLocal(["hideRatingsOnesDigit", ...RULES_KEYS]);
	const wouldBeExact =
		s.hideRatingsOnesDigit &&
		rulesFrom({ ...s, hideRatingsOnesDigitUserTeamToo: false }).exactTids
			.length > 0;
	return {
		shown: wouldBeExact,
		exact: wouldBeExact && !s.hideRatingsOnesDigitUserTeamToo,
	};
};
