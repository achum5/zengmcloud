// WHAT A GM WANTS TO BE TOLD in an online league, as they set it themselves on
// the Multiplayer page. It is kept beside who runs their team, and goes with
// them.

// How many picks before theirs they hear that it's close. (That they're on the
// clock everybody hears.)
export const PICKS_AWAY = [10, 5, 3, 2, 1] as const;
export const FIRST_PICKS_AWAY: readonly number[] = [3, 2, 1];

export type GmAlerts = {
	picksAway: number[];
	// Theirs on Discord, for the league's posts there to mention them by.
	discordId?: string;
};

const DISCORD_ID = /^\d{17,20}$/;
export const readDiscordId = (text: string) => {
	const id = text.trim().replace(/^<@!?(\d+)>$/, "$1");
	return DISCORD_ID.test(id) ? id : undefined;
};

// As somebody's device or the room has them, which can be anything.
export const readGmAlerts = (value: any): GmAlerts | undefined => {
	if (!Array.isArray(value?.picksAway)) {
		return;
	}
	const discordId =
		typeof value.discordId === "string"
			? readDiscordId(value.discordId)
			: undefined;
	return {
		picksAway: PICKS_AWAY.filter((n) => value.picksAway.includes(n)),
		...(discordId === undefined ? {} : { discordId }),
	};
};
