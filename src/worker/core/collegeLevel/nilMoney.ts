import {
	collegeMoneyScale,
	nilBudgetBase,
	nilPayShare,
	nilValueForPct,
} from "../../../common/collegeNil.ts";
import g from "../../util/g.ts";

// The league's college money at its salary cap (common/collegeNil.ts): school
// finances by the cap, NIL by the cap and the NIL Scale setting.
export const moneyScale = () => collegeMoneyScale(g.get("salaryCap"));

export const nilScale = () => g.get("collegeNilScale") * moneyScale();

// A returning player's ask of his own school: his value by where he ranks
// among college players (0 = the best) times its money, at least $5K.
export const returningNilAsk = (pct: number, prestige: number) =>
	Math.max(
		5,
		Math.round((nilValueForPct(pct) * nilScale() * nilPayShare(prestige)) / 5) *
			5,
	);

// A transfer's ask (portal.ts): his value, which each school pays its share
// of.
export const transferNilAsk = (pct: number) =>
	Math.max(5, Math.round((nilValueForPct(pct) * nilScale()) / 5) * 5);

// A program's NIL budget before the athletic director moves it
// (athleticDirector.ts nilBudgetOf).
export const baseNilBudget = (prestige: number) =>
	Math.round((nilBudgetBase(prestige) * nilScale()) / 10) * 10;
