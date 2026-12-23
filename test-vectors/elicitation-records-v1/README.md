# Consent notification pointers

`push-new.json` and `push-retraction.json` pin the phone push contract for
approval cards. The wire uses the `elicitation` kind and `elicitationId` key,
including for `acc_` identifiers. Agent attribution is added only to deliveries.

The legacy list/get/answer, requester, freeze and retire vectors were removed from
main after retirement. Their immutable tags remain available to pinned consumers.
