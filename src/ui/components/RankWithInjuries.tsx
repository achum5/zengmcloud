import type { ReactNode } from "react";

// A team's rank in a rating category, healthy or with injuries (Power
// Rankings, and the college side's Efficiency Ratings): the injured version
// shows only where it differs, green when better, red when worse.
const RankWithInjuries = ({
	actualShowHealthy,
	current,
	currentIsBetter,
	healthy,
	same,
}: {
	actualShowHealthy: boolean;
	current: ReactNode;
	// Compared on the underlying RANKS, not on what is rendered - once these are
	// letter grades, comparing them would be a string comparison.
	currentIsBetter: boolean;
	healthy: ReactNode;
	same: boolean;
}) => {
	if (actualShowHealthy || same) {
		return <>{healthy}</>;
	}

	return (
		<span className={currentIsBetter ? "text-success" : "text-danger"}>
			{current}
		</span>
	);
};

export default RankWithInjuries;
