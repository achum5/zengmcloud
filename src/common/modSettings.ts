// THE LEAGUE SETTINGS THAT ARE A MOD'S TO CHANGE TOO in a league with a server
// of its own (leaguePeople.ts), and what they can be. The rest are the
// commissioners'.

import type { GameAttributesLeague } from "./types.ts";

const isBoolean = (value: unknown) => typeof value === "boolean";
const MOD_SETTINGS: Partial<
	Record<keyof GameAttributesLeague, (value: unknown) => boolean>
> = {
	cpuNoMoves: isBoolean,
	smartCpu: isBoolean,
	smartCpuDraftTrades: isBoolean,
};

export const isModSetting = (key: string) => Object.hasOwn(MOD_SETTINGS, key);

export const areModSettings = (settings: unknown) => {
	const entries = Object.entries(settings ?? {});
	return (
		entries.length > 0 &&
		entries.every(
			([key, value]) =>
				isModSetting(key) &&
				MOD_SETTINGS[key as keyof GameAttributesLeague]!(value),
		)
	);
};
