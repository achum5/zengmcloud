// A real player with no photo of his own has the game's blank head and
// shoulders where the photo would be.
export const BLANK_FACE = "/img/blank-face.png";

// THE PHOTO OF HIM, if there is one: the blank picture isn't. Asked wherever
// a man with a photo is treated otherwise than one with only a drawn face -
// in 3D a photo can't be made a head of, so he is a silhouette there; a man
// with no photo is made from his drawn face, which every player has.
export const photoOf = (imgURL: string | undefined): string | undefined =>
	imgURL && !imgURL.endsWith(BLANK_FACE) ? imgURL : undefined;
