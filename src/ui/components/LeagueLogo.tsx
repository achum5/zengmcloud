import { useLocal } from "../util/local.ts";

// The pro or college league's logo, where Real Team Info gave one
// (League Settings, a league file or Real Team Info): beside the league's history pages' titles.
export const LeagueLogo = ({ college }: { college?: boolean }) => {
	const { collegeLeagueLogo, leagueLogo } = useLocal([
		"collegeLeagueLogo",
		"leagueLogo",
	]);
	const url = college ? collegeLeagueLogo : leagueLogo;
	if (!url) {
		return null;
	}
	return (
		<img
			src={url}
			alt={college ? "College" : "Pro"}
			className="float-end ms-3 mb-2"
			style={{ height: 64, maxWidth: 160, objectFit: "contain" }}
		/>
	);
};
