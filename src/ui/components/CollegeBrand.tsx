import { useMemo } from "react";
import {
	collegeBrandLogo,
	collegeBrandName,
	collegeBrandTitleText,
	type CollegeBrandKey,
} from "../../common/collegeBrands.ts";
import { useLocal } from "../util/local.ts";

// A college page's name and logo: a School Info file's real ones
// (common/collegeBrands.ts), else the game's own name and no logo. With a
// logo, `titleLogo` is the page's title for useTitleBar: the logo, then
// what's left of the name (and `titleAfter`, a page of its own: "Ballots").
export const useCollegeBrand = (key: CollegeBrandKey, titleAfter = "") => {
	const { collegeBrands } = useLocal(["collegeBrands"]);
	const name = collegeBrandName(collegeBrands, key);
	const imgURL = collegeBrandLogo(collegeBrands, key);
	const titleLogo = useMemo(
		() =>
			imgURL
				? {
						imgURL,
						text: `${collegeBrandTitleText(name, imgURL)} ${titleAfter}`.trim(),
					}
				: undefined,
		[imgURL, name, titleAfter],
	);
	return { name, imgURL, titleLogo };
};
