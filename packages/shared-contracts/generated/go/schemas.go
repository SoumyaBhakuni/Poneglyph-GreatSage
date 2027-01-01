package contracts

const (
	SchemaAgreementV1              = "agreement.v1"
	SchemaBillV1                   = "bill.v1"
	SchemaIdentificationDocumentV1 = "identification-document.v1"
)

var SupportedSchemaVersions = map[string]string{
	"agreement":               SchemaAgreementV1,
	"bill":                    SchemaBillV1,
	"identification_document": SchemaIdentificationDocumentV1,
}
