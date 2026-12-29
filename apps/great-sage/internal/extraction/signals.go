package extraction

import "strings"

func ExtractEntityCandidates(parsed map[string]any) []map[string]any {
	out := make([]map[string]any, 0)

	if holder, ok := parsed["holderName"].(string); ok && strings.TrimSpace(holder) != "" {
		out = append(out, map[string]any{
			"type": "person",
			"name": strings.TrimSpace(holder),
		})
	}
	if authority, ok := parsed["issuingAuthority"].(string); ok && strings.TrimSpace(authority) != "" {
		out = append(out, map[string]any{
			"type": "government_body",
			"name": strings.TrimSpace(authority),
		})
	}

	for _, key := range []string{"supplier", "customer"} {
		obj, ok := parsed[key].(map[string]any)
		if !ok {
			continue
		}
		if name, ok := obj["name"].(string); ok && strings.TrimSpace(name) != "" {
			out = append(out, map[string]any{
				"type": "company",
				"name": strings.TrimSpace(name),
				"role": key,
			})
		}
	}

	if parties, ok := parsed["parties"].([]any); ok {
		for _, raw := range parties {
			party, ok := raw.(map[string]any)
			if !ok {
				continue
			}
			name, _ := party["name"].(string)
			if strings.TrimSpace(name) == "" {
				continue
			}
			entry := map[string]any{
				"type": "entity",
				"name": strings.TrimSpace(name),
			}
			if role, ok := party["role"].(string); ok && strings.TrimSpace(role) != "" {
				entry["role"] = strings.TrimSpace(role)
			}
			out = append(out, entry)
		}
	}

	return out
}

func BuildRelationshipSuggestions(docType string, entities []map[string]any) []map[string]any {
	out := make([]map[string]any, 0)
	if len(entities) < 2 {
		return out
	}

	switch strings.ToLower(strings.TrimSpace(docType)) {
	case "bill":
		var supplier, customer string
		for _, e := range entities {
			role, _ := e["role"].(string)
			name, _ := e["name"].(string)
			if role == "supplier" && supplier == "" {
				supplier = name
			}
			if role == "customer" && customer == "" {
				customer = name
			}
		}
		if supplier != "" && customer != "" {
			out = append(out, map[string]any{
				"source": supplier,
				"target": customer,
				"type":   "billed_to",
			})
		}
	case "agreement":
		first, _ := entities[0]["name"].(string)
		for i := 1; i < len(entities); i++ {
			other, _ := entities[i]["name"].(string)
			if first != "" && other != "" {
				out = append(out, map[string]any{
					"source": first,
					"target": other,
					"type":   "party_to_agreement",
				})
			}
		}
	}
	return out
}
