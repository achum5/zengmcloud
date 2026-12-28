// The link stays good for as long as the page is open (a phone can ask first
// whether to download, and a big file takes a while): letGo when done with it.
export const downloadBlob = (fileName: string, blob: Blob) => {
	const url = URL.createObjectURL(blob);
	const a = document.createElement("a");
	a.download = fileName;
	a.href = url;
	a.dataset.downloadurl = [blob.type, a.download, a.href].join(":");
	a.style.display = "none";

	document.body.append(a);
	a.click();

	document.body.removeChild(a);

	return {
		url,
		letGo: () => {
			URL.revokeObjectURL(url);
		},
	};
};

export const downloadFile = (
	fileName: string,
	contents: string | Uint8Array<ArrayBuffer>[],
	mimeType: string,
) => {
	const { letGo } = downloadBlob(
		fileName,
		// Magic number from http://stackoverflow.com/a/18925211/786644 to force UTF-8 encoding
		new Blob(typeof contents === "string" ? ["\ufeff", contents] : contents, {
			type: mimeType,
		}),
	);
	setTimeout(letGo, 1500);
};
