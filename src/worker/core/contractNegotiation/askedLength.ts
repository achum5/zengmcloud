import type { Negotiation } from "../../../common/types.ts";
import g from "../../util/g.ts";
import { getContractStartSeason } from "../../util/getContractStartSeason.ts";

// The last season of the deal he asks for, in the lengths this league allows:
// his own, or the shortest one when his isn't allowed. A negotiation offers
// every allowed length, priced up from this one (generateContractOptions).
export const askedExp = (exp: number) => {
	const startSeason = getContractStartSeason();
	const shortest = startSeason + g.get("minContractLength") - 1;
	const longest = startSeason + g.get("maxContractLength") - 1;
	return exp >= shortest && exp <= longest ? exp : shortest;
};

// Whether a deal ending in `exp` can be signed in this negotiation, where he
// asks for one ending in `wantedExp`: any allowed length, except that with
// the resignAskedLengthOnly setting a re-signing is only for the years he
// asks for.
export const lengthAllowed = (
	negotiation: Pick<Negotiation, "resigning">,
	exp: number,
	wantedExp: number,
) =>
	!negotiation.resigning ||
	!g.get("resignAskedLengthOnly") ||
	exp === askedExp(wantedExp);
