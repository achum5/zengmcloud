import {
	type CoarseRatingsLevel,
	coarseAtLevel,
	shownCoarseLevel,
} from "../../common/coarsenRating.ts";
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

// Whether ratings are shown coarse on this page's side (pro or college).
export const useCoarseRatingsHere = (): boolean => {
	const { hideRatingsOnesDigit } = useLocal(["hideRatingsOnesDigit"]);
	const level = useCoarseLevel();
	const side = useLevelSide();
	return hideRatingsOnesDigit && coarseAtLevel(level, side ?? "pro");
};
