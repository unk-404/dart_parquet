/// Schema projection (top-level or dotted leaf paths) for the reader.
library;

import '../format/parquet_format.dart';
import '../util/errors.dart';
import 'schema.dart';

/// A source schema pruned to a set of requested columns.
///
/// [sourceColumns] are the original leaf descriptors in projected leaf order;
/// [schema] is the reconstructed schema containing only those leaves and the
/// groups needed to reach them.
final class ProjectedSchema {
  ProjectedSchema({required this.schema, required this.sourceColumns});

  /// Projected schema tree.
  final ParquetSchema schema;

  /// Original leaf descriptors, in the same order as [schema]'s leaves.
  final List<ColumnDescriptor> sourceColumns;
}

/// Projects [source] to [names].
///
/// A name may be a top-level field (`struct`, `list_int`) or a dotted leaf
/// path (`struct.a`, `list_int.list.element`). An empty/null list keeps all
/// columns. Unknown names throw [ParquetFormatException].
ProjectedSchema projectSchema(ParquetSchema source, List<String>? names) {
  if (names == null || names.isEmpty) {
    return ProjectedSchema(schema: source, sourceColumns: source.columns);
  }
  return projectPaths(source, [
    for (final name in names)
      if (source.root.children.any((node) => node.name == name))
        [name]
      else
        name.split('.'),
  ]);
}

/// Resolves paths by segment; literal dots in a field name remain significant.
ProjectedSchema projectPaths(
  ParquetSchema source,
  Iterable<List<String>> paths,
) {
  final selected = <int>{};
  for (final path in paths) {
    if (path.isEmpty) throw ArgumentError('An empty field path has no column');
    var node = source.root;
    for (final segment in path) {
      node = node.children.firstWhere(
        (child) => child.name == segment,
        orElse: () => throw ParquetFormatException('no such column: $path'),
      );
    }
    selected.addAll(_leafIndices(node));
  }
  return projectLeaves(source, selected);
}

ProjectedSchema projectLeaves(ParquetSchema source, Set<int> leaves) {
  final selected = {...leaves};
  for (final node in _groups(source.root)) {
    if (node.logicalType?.kind != LogicalTypeKind.map) continue;
    final indices = _leafIndices(node);
    if (indices.any(selected.contains)) selected.addAll(indices);
  }
  if (selected.length == source.columns.length) {
    return ProjectedSchema(schema: source, sourceColumns: source.columns);
  }

  bool include(SchemaNode node) {
    if (node.isLeaf) return selected.contains(node.leafIndex);
    return node.children.any(include);
  }

  List<SchemaNode> includedChildren(SchemaNode node) => [
    for (final child in node.children)
      if (include(child)) child,
  ];

  final elements = <SchemaElement>[];
  void emit(SchemaNode node, {required bool isRoot}) {
    final children = node.isLeaf
        ? const <SchemaNode>[]
        : includedChildren(node);
    elements.add(
      _cloneElement(node, isRoot: isRoot, childCount: children.length),
    );
    for (final child in children) {
      emit(child, isRoot: false);
    }
  }

  emit(source.root, isRoot: true);
  final projected = ParquetSchema.fromSchemaElements(elements);
  final sourceColumns = <ColumnDescriptor>[
    for (final column in source.columns)
      if (selected.contains(column.leafIndex)) column,
  ];
  return ProjectedSchema(schema: projected, sourceColumns: sourceColumns);
}

Iterable<SchemaNode> _groups(SchemaNode node) sync* {
  if (node.isGroup) {
    yield node;
    for (final child in node.children) {
      yield* _groups(child);
    }
  }
}

Iterable<int> _leafIndices(SchemaNode node) sync* {
  if (node.isLeaf) {
    yield node.leafIndex!;
    return;
  }
  for (final child in node.children) {
    yield* _leafIndices(child);
  }
}

SchemaElement _cloneElement(
  SchemaNode node, {
  required bool isRoot,
  required int childCount,
}) {
  final logical = node.logicalType;
  return SchemaElement(
    type: isRoot ? null : node.physicalType,
    typeLength: node.typeLength,
    repetitionType: isRoot ? null : node.repetition,
    name: node.name,
    numChildren: node.isLeaf ? null : childCount,
    convertedType: node.convertedType,
    scale: node.scale,
    precision: node.precision,
    fieldId: node.fieldId,
    logicalType: logical,
  );
}
