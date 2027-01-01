import { useEffect, useState } from "react";

// What a face is made from a photo by, for a model to read. Undefined till it
// is in: 90 KB of words, fetched where it is copied and not with the page - and
// not as it is copied, which Safari only allows right at the tap.
export const useFacePrompt = () => {
	const [prompt, setPrompt] = useState<string>();
	useEffect(() => {
		let here = true;
		import("../../common/faceFromPhotoPrompt.ts").then(
			({ FACE_FROM_PHOTO_PROMPT }) => {
				if (here) {
					setPrompt(FACE_FROM_PHOTO_PROMPT);
				}
			},
			() => {},
		);
		return () => {
			here = false;
		};
	}, []);
	return prompt;
};
