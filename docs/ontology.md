# The ontology

The schema file, the rules it sets for writes, changing it, and importing OWL. The [architecture](architecture.md) says why, and the [HTTP API](api.md#12-ontology) how to deploy it.

> **Status (2026-12-23):** the compiler, the rules and the importer work and are tested on their own. Deploying a schema and merging schemas between branches happen in the writer and lifecycle areas.

## The schema file

A TOML file that you keep in Git. [`example.toml`](../engine/ontology/example.toml) is a complete one.

```toml
format = 1
name = "company"

[entity.Agent]
abstract = true
properties.name = { type = "text", required = true, language = "en" }

[entity.Person]
extends = "Agent"
properties.email = { type = "string", unique = true }

[entity.Company]
extends = "Agent"

[passage.Paragraph]
properties.page = "int"

[relation.works_at]
from = "Person"
to = "Company"
inverse = "employs"
max_out = 3

[relation.mentions]
from = "Paragraph"
to = "Agent"
```

Names have up to 64 letters, digits and `_`, and start with a letter.

### Entity and passage types

| Setting | Meaning |
|---|---|
| `extends` | One parent type or a list. **A search for the parent also finds this type** |
| `abstract` | No record has this type itself, only its subtypes |
| `properties.x` | A type word, or a table with the settings below |
| `description` | For people. Changes nothing |

An entity type can't extend a passage type, or the other way round.

### Properties

| Setting | Meaning |
|---|---|
| `type` | `text`, `string`, `int`, `float`, `bool`, `date`, `datetime` or `enum` |
| `values` | The allowed strings of an `enum` |
| `many` | Holds a list |
| `required` | A record without it is refused. An empty list counts as missing |
| `unique` | No two records of this type or its subtypes share a value. Not for `text`, and not on relations |
| `weight`, `language` | For `text`: its weight in word search, and the language for stemming |

- **`text` is searched as words, and `string` is matched exactly.**
- **One property name means one thing.** Two types may both have `name`, but not with different value types.
- Rules add up. If a parent requires a property, so does every subtype.
- Times run from the year 1677 to 2262.
- `id`, `type`, `key`, `source`, `confidence`, `valid_from`, `valid_to` and `acl` are fields that every record has, so no property can take these names.

### Relations

| Setting | Meaning |
|---|---|
| `from`, `to` | The types at each end: one or a list. Subtypes are accepted too |
| `inverse` | A second name, for reading the relation backwards. Write with the main name |
| `symmetric` | No direction, like `knows`. It is stored once and followed both ways |
| `chain` | A query may follow it step by step, as for a part of a part. Implied links are never stored |
| `weight` | How strongly it counts when a search expands over the graph. The default is 1 |
| `min_out`, `max_out` | How many of these a `from` record has. For a symmetric relation, both sides count together |
| `min_in`, `max_in` | How many reach a `to` record |
| `properties.x` | As above |

Counts hold for every type at that end. To ask for a count on one type only, use a separate relation.

## Rules when writing

A write is refused as a whole if a rule breaks, and the error lists every violation. Dates and times are sent as strings, and so can large integers be.

**A rule looks only at a record and its direct relations.** The compiler guarantees that: the check has access to nothing else. So "no cycles" isn't possible. In return, a write or a merge checks only what changed, however large the graph is.

- Deleting a record that still has relations is refused, unless the same write deletes them.
- A record that needs a relation must be written together with it.

## Changing the ontology

`changes` in the program below, and `POST …/ontology/check`, show what a new version means before you deploy it.

| Change | Existing records |
|---|---|
| New type, property or relation. New enum value. Looser counts. Weights, chains, names of inverses, descriptions | Not read at all |
| New required or unique property, other value type, fewer enum values, tighter counts, fewer types at an end, other parents | Records of the types it concerns are checked again |
| Type, property or relation removed | Refused while a record still uses it |

- **A schema that existing records break is refused.** Nothing is converted. To change a property's type, add a new property and move the values.
- **Renaming is removing and adding.**
- On branches, two versions merge setting by setting. If both sides changed the same setting, it is a conflict to review. If both files changed, the merged file loses its comments.

## Importing OWL and RDF

```sh
blood build engine/ontology-tool --release -o norma-ontology
norma-ontology import company company.ttl people.owl > schema.toml 2> report.txt
norma-ontology check schema.toml
norma-ontology changes old.toml schema.toml
```

It reads Turtle, N-Triples and RDF/XML. It opens only the files that you name, and never follows `owl:imports` or loads an entity from the web. **It only writes a file. Read the report, edit the schema, and then deploy it.**

| OWL | Here |
|---|---|
| Class, `subClassOf`, union, `disjointUnionOf` | Types and `extends` |
| Object property, `inverseOf`, symmetric, transitive | Relation, `inverse`, `symmetric`, `chain` |
| Data property with an XSD type or a list of values | Property |
| Functional, inverse functional | At most one, on either side |
| `minCardinality`, `someValuesFrom` and similar | A count or `required`, if it means the same for every type at that end |
| `hasKey` with one data property | `unique` |
| `disjointWith` | Holds by itself, because a record has one type. Reported if a type is below both |
| Property hierarchies, property chains, complements, `hasValue`, `sameAs`, SWRL rules and anything else | **Not converted, and listed** |

**The report has a line for everything that was not carried over.** The importer marks each statement that it used, and reports every one without a mark, even of a kind that it doesn't know. It also names every place where OWL means something else:

- **Domain and range.** In OWL, `worksAt` with the domain `Person` makes everything with a job a person. Here, a job of something that isn't a person is refused.
- **Counts.** In OWL, two employers for a functional `worksAt` are concluded to be the same company. Here, the second is refused.
- **Equivalent classes.** OWL puts every record that fits the definition into the class. Here, a record has the type that it was written with.

Individuals are records, so they are counted and left out. Import them as data.

Tried on the Pizza ontology, BFO, a FIBO module and an import file of the Gene Ontology. **schema.org gives types only:** it uses `domainIncludes` and `rangeIncludes`, which aren't RDFS, so its 1,500 or so properties end up in the report.
