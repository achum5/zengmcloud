import { g } from "../../util/index.ts";

// Whether CPU teams decide by the smart CPU's worth (docs/smart-cpu.md), on
// vanilla's rules: free agency, re-signing, the trade screens and the trade
// difficulty stay vanilla's; CPU teams trade among themselves, sign, re-sign,
// draft and cut by the smart CPU's worth, and turn down a human's offer that
// vanilla would take if it goes against their direction or helps a rival
// contender more than them (smartCpu/humanTrades.ts). Basketball only.
export const smartVanillaOn = () =>
	__SPORT === "basketball" && !!g.get("smartCpu") && !g.get("cpuNoMoves");
