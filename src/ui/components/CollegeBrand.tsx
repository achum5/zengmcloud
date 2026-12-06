import {
	collegeBrandLogo,
	collegeBrandName,
	type CollegeBrandKey,
} from "../../common/collegeBrands.ts";
import { useLocal } from "../util/local.ts";

// A college page's name and logo: a School Info file's real ones
// (common/collegeBrands.ts), else the game's own name and no logo.
export const useCollegeBrand = (key: CollegeBrandKey) => {
	const { collegeBrands } = useLocal(["collegeBrands"]);
	return {
		name: collegeBrandName(collegeBrands, key),
		imgURL: collegeBrandLogo(collegeBrands, key),
	};
};

export const CollegeBrandLogo = ({
	brand,
}: {
	brand: { name: string; imgURL: string | undefined };
}) =>
	brand.imgURL ? (
		<img
			src={brand.imgURL}
			alt={brand.name}
			className="d-block mb-3"
			style={{ height: 32, maxWidth: "100%", objectFit: "contain" }}
		/>
	) : null;
