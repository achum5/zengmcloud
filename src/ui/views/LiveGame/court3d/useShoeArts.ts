import { useEffect, useState } from "react";
import "./shoeArtLoad.ts";
import { onShoeArt } from "./shoeArt.ts";

// A count that goes up each time a shoe's picture comes in, so whatever
// dresses players with them can dress them again.
export const useShoeArts = (): number => {
	const [version, setVersion] = useState(0);
	useEffect(
		() =>
			onShoeArt(() => {
				setVersion((v) => v + 1);
			}),
		[],
	);
	return version;
};
