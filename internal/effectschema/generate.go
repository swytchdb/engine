/*
 * Copyright 2026 Swytch Labs BV
 *
 * This file is part of Swytch.
 *
 * Swytch is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of
 * the License, or (at your option) any later version.
 *
 * Swytch is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with Swytch. If not, see <https://www.gnu.org/licenses/>.
 *
 * Additional permissions under GNU AGPL version 3 section 7 apply to
 * this file. See the NOTICE.md file distributed with this source code
 * for the current set of additional permissions.
 */

// Package effectschema compiles partitioned composite schemas into effect builders.
package effectschema

import (
	"bytes"
	"fmt"
	"go/token"
	"text/scanner"
	"unicode"
)

// Schema type and merge-policy keywords shared by parsing and code generation.
const (
	setMethod      = "Set"
	typeBool       = "bool"
	typeUint8      = "uint8"
	typeUint32     = "uint32"
	typeInt64      = "int64"
	typeFloat64    = "float64"
	typeString     = "string"
	typeBytes      = "bytes"
	typeMap        = "map"
	typeList       = "list"
	typeSet        = "set"
	policyReplace  = "replace"
	policyAdditive = "additive"
	policyMax      = "max"
	policyLexical  = "lexical"
	policyLatch    = "latch"
)

type lexeme struct {
	text string
	pos  scanner.Position
}

type field struct {
	latch             bool
	name, typ, policy string
	element, keyType  string
	args              []string
}

type declaration struct {
	name   string
	fields []field
	params []string
}

func exported(name string) string {
	var result []rune

	start := true

	for _, r := range name {
		if r == '_' {
			start = true

			continue
		}

		if start {
			r = unicode.ToUpper(r)
			start = false
		}

		result = append(result, r)
	}

	return string(result)
}

func parse(source []byte) ([]declaration, error) {
	var s scanner.Scanner
	s.Init(bytes.NewReader(source))
	s.Mode = scanner.ScanIdents | scanner.ScanComments | scanner.SkipComments

	var scanErr error

	s.Error = func(s *scanner.Scanner, message string) {
		if scanErr == nil {
			scanErr = fmt.Errorf("%s: %s", s.Position, message)
		}
	}

	var tokens []lexeme
	for kind := s.Scan(); kind != scanner.EOF; kind = s.Scan() {
		tokens = append(tokens, lexeme{s.TokenText(), s.Position})
	}

	if scanErr != nil {
		return nil, scanErr
	}

	tokens = append(tokens, lexeme{"<eof>", s.Pos()})
	i := 0
	fail := func(message string) error {
		return fmt.Errorf("%s: %s (got %q)", tokens[i].pos, message, tokens[i].text)
	}
	expect := func(want string) error {
		if tokens[i].text != want {
			return fail("expected " + want)
		}

		i++

		return nil
	}
	identifier := func() (string, error) {
		name := tokens[i].text
		if name == "_" || !token.IsIdentifier(name) {
			return "", fail("expected identifier")
		}

		i++

		return name, nil
	}

	var declarations []declaration

	globalNames := map[string]bool{}

	for tokens[i].text != "<eof>" {
		if err := expect("type"); err != nil {
			return nil, err
		}

		name, err := identifier()
		if err != nil {
			return nil, err
		}

		if !token.IsExported(name) {
			return nil, fail("type names must be exported")
		}

		for _, symbol := range []string{name, "New" + name, name + "FromSnap", name + "Type"} {
			if globalNames[symbol] {
				return nil, fail("duplicate generated name " + symbol)
			}

			globalNames[symbol] = true
		}

		d := declaration{name: name}

		if tokens[i].text == "<" {
			i++
			seen := map[string]bool{}

			for {
				param, err := identifier()
				if err != nil {
					return nil, err
				}

				if seen[param] || scalarType(param) || param == name || !token.IsExported(param) {
					return nil, fail("invalid or duplicate type parameter " + param)
				}

				seen[param] = true
				d.params = append(d.params, param)

				if tokens[i].text != "," {
					break
				}

				i++
			}

			if err := expect(">"); err != nil {
				return nil, err
			}
		}

		if err := expect("{"); err != nil {
			return nil, err
		}
		// Do not shadow the embedded buffer or its effect/low-level methods.
		methods := map[string]bool{"Composite": true, "MapEffect": true, "Emit": true, "EmitPartition": true, "Field": true, "ApplyField": true, "Get": true, setMethod: true, "Remove": true, "Replace": true, "Child": true, "Snapshot": true, "Clear": true, "Runtime": true, "Lookup": true}

		for tokens[i].text != "}" {
			f := field{policy: policyReplace}

			f.name, err = identifier()
			if err != nil {
				return nil, err
			}

			if err := expect(":"); err != nil {
				return nil, err
			}

			f.typ = tokens[i].text
			if f.typ != typeMap && !token.IsIdentifier(f.typ) {
				return nil, fail("unsupported field type " + f.typ)
			}

			i++

			switch f.typ {
			case typeMap, typeList, typeSet:
				if err := expect("<"); err != nil {
					return nil, err
				}

				if f.typ == typeMap {
					f.keyType, err = identifier()
					if err != nil {
						return nil, err
					}

					if f.keyType != typeString {
						return nil, fail("map keys must be string")
					}

					if err := expect(","); err != nil {
						return nil, err
					}
				}

				f.element, err = identifier()
				if err != nil {
					return nil, err
				}

				if !scalarType(f.element) {
					return nil, fail("collection elements must be scalar")
				}

				if f.typ == typeSet && f.element != typeString {
					return nil, fail("set members must be string")
				}

				if err := expect(">"); err != nil {
					return nil, err
				}
			}

			if f.element == "" && tokens[i].text == "<" {
				i++

				for {
					arg, err := identifier()
					if err != nil {
						return nil, err
					}

					f.args = append(f.args, arg)

					if tokens[i].text != "," {
						break
					}

					i++
				}

				if err := expect(">"); err != nil {
					return nil, err
				}
			}

			var policies []string

			if tokens[i].text == "[" {
				i++

				for {
					policy, err := identifier()
					if err != nil {
						return nil, err
					}

					policies = append(policies, policy)

					if tokens[i].text != "," {
						break
					}

					i++
				}

				if err := expect("]"); err != nil {
					return nil, err
				}
			} else if token.IsIdentifier(tokens[i].text) && tokens[i+1].text != ":" {
				policies = append(policies, tokens[i].text)
				i++
			}

			basePolicy := false

			for _, policy := range policies {
				if policy == policyLatch {
					if f.latch || (!scalarType(f.typ) && f.typ != typeMap) {
						return nil, fail("latch requires a scalar or map and may occur once")
					}

					f.latch = true
				} else {
					if basePolicy {
						return nil, fail("multiple base merge policies")
					}

					basePolicy = true
					f.policy = policy
				}
			}

			switch f.policy {
			case policyReplace:
			case policyLexical:
				if f.typ != typeList && f.typ != typeMap {
					return nil, fail("lexical requires a list or map")
				}
			case policyAdditive:
				if f.typ != typeInt64 && f.typ != typeFloat64 {
					return nil, fail("additive requires int64 or float64")
				}
			case policyMax:
				if f.typ != typeInt64 {
					return nil, fail("max requires int64")
				}
			default:
				return nil, fail("unsupported merge policy " + f.policy)
			}

			getter := exported(f.name)
			if !token.IsExported(getter) {
				return nil, fail("field must produce an exported Go name")
			}

			names := []string{getter}
			if scalarType(f.typ) {
				names = append(names, operation(f)+getter, getter+"Value")
				if f.latch {
					names = append(names, setMethod+getter+"Latched")
					if operation(f) != setMethod {
						names = append(names, setMethod+getter)
					}
				}
			} else {
				names = append(names, setMethod+getter)
			}

			for _, method := range names {
				if methods[method] {
					return nil, fail("duplicate or reserved method " + method)
				}

				methods[method] = true
			}

			d.fields = append(d.fields, f)

			if tokens[i].text == ";" || tokens[i].text == "," {
				i++
			}
		}

		i++

		declarations = append(declarations, d)
	}

	if len(declarations) == 0 {
		return nil, fmt.Errorf("schema must declare at least one type")
	}

	declared := map[string]declaration{}
	for _, d := range declarations {
		declared[d.name] = d
	}

	for _, d := range declarations {
		params := map[string]bool{}
		for _, param := range d.params {
			params[param] = true
		}

		for _, f := range d.fields {
			if scalarType(f.typ) && len(f.args) > 0 {
				return nil, fmt.Errorf("scalar %s cannot have type arguments", f.typ)
			}

			if scalarType(f.typ) || f.element != "" {
				continue
			}

			if params[f.typ] {
				if len(f.args) > 0 {
					return nil, fmt.Errorf("type parameter %s cannot have arguments", f.typ)
				}

				continue
			}

			ref, ok := declared[f.typ]
			if !ok {
				return nil, fmt.Errorf("%s.%s: unknown composite type %s", d.name, f.name, f.typ)
			}

			if len(f.args) != len(ref.params) {
				return nil, fmt.Errorf("%s requires %d type arguments", f.typ, len(ref.params))
			}

			for _, arg := range f.args {
				if scalarType(arg) || params[arg] {
					continue
				}

				known, ok := declared[arg]
				if !ok || len(known.params) > 0 {
					return nil, fmt.Errorf("invalid type argument %s", arg)
				}
			}
		}
	}

	return declarations, nil
}

func operation(f field) string {
	switch f.policy {
	case policyAdditive:
		return "Add"
	case policyMax:
		return "Max"
	default:
		return setMethod
	}
}
