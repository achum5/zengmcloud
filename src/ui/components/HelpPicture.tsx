// A picture of a screen, in a HelpPopover: public/<sport>/img/help (or
// public/img/help, where it is the same in both sports), one in the
// colors of each theme.
export const HelpPicture = ({ alt, name }: { alt: string; name: string }) => (
	<img
		alt={alt}
		className="d-block border rounded mt-1 mw-100"
		src={`/img/help/${name}-${window.getTheme()}.webp`}
	/>
);
