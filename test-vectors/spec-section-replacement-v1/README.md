# Specification section replacement fixture

`replacement-sections.json` holds two generated specification sections,
`constraints` and `acceptance_sketch`, with invented content. They are large on
purpose: the spec campaign test
`authorised_section_replacement_is_byte_identical_without_an_llm_pass` applies them
as owner-authorised replacements and checks that every byte arrives unchanged. The
test pins the SHA-256 of the file and of each section.
