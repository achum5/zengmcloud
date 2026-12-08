// The school a tap on the college top bar's tournament link was made for
// (the one you were looking at): the national tournament's page opens on
// its region. Taken once, by the page it opens.
let pending: number | undefined;

export const setTourneySchool = (tid: number | undefined) => {
	pending = tid;
};

export const takeTourneySchool = () => {
	const tid = pending;
	pending = undefined;
	return tid;
};
