// Which of the two the main page's buttons promised: New League opens on that
// one, and a league started any other way is single player till it's switched
// there.

let online = false;

export const setNextLeagueOnline = (next: boolean) => {
	online = next;
};

export const takeNextLeagueOnline = () => {
	const next = online;
	online = false;
	return next;
};
