
echo "$artifact_sha256  $artifact_archive" | sha256sum -c -
rm -rf "$artifact_unpack"
mkdir -p "$artifact_unpack"
tar -xzf "$artifact_archive" -C "$artifact_unpack" "$artifact_member"
mkdir -p "$destination_dir"
mv "$artifact_unpack/$artifact_member" "$destination"
chmod 0755 "$destination"
rm -rf "$artifact_unpack" "$artifact_archive"
