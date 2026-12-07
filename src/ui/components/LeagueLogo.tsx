import { useMemo } from "react";
import { collegeBrandTitleText } from "../../common/collegeBrands.ts";
import { useLocal } from "../util/local.ts";

// The pro or college league's logo, where Real Team Info gave one (League
// Settings, a league file or Real Team Info), as the start of a history
// page's title for useTitleBar: the logo, then the words of the title it
// doesn't say (nba.png + "NBA History" = the logo, then "History").
export const useLeagueTitleLogo = (college: boolean, title: string) => {
	const { collegeLeagueLogo, leagueLogo } = useLocal([
		"collegeLeagueLogo",
		"leagueLogo",
	]);
	const imgURL = college ? collegeLeagueLogo : leagueLogo;
	return useMemo(
		() =>
			imgURL
				? { imgURL, text: collegeBrandTitleText(title, imgURL) }
				: undefined,
		[imgURL, title],
	);
};
