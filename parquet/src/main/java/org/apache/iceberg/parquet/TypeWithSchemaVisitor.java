/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.parquet;

import java.util.ArrayDeque;
import java.util.List;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.ListLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.MapLogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;

/**
 * Visitor for traversing a Parquet type with a companion Iceberg type.
 *
 * @param <T> the Java class returned by the visitor
 */
public class TypeWithSchemaVisitor<T> {
  @SuppressWarnings("checkstyle:VisibilityModifier")
  protected ArrayDeque<String> fieldNames = new ArrayDeque<>();

/**
 * 访问不同类型，使用提供的访问者执行特定类型的操作。
 * 该方法支持访问 Iceberg 类型和 Parquet 类型，处理原始类型、结构类型、列表、映射和变体类型。
 *
 * @param iType Iceberg 类型，可以为 null。
 * @param type Parquet 类型，不应为 null。
 * @param visitor 实现 TypeWithSchemaVisitor 接口的访问者，用于访问不同类型。
 * @param <T> 访问者返回的泛型类型。
 * @return 访问的结果，由访问者确定。
 */
@SuppressWarnings("checkstyle:CyclomaticComplexity")
public static <T> T visit(
    org.apache.iceberg.types.Type iType, Type type, TypeWithSchemaVisitor<T> visitor) { //visitor是子类，实现了一系列message等函数
  // 处理类型为消息类型的情况
  if (type instanceof MessageType) {
    Types.StructType struct = iType != null ? iType.asStructType() : null;
    return visitor.message(
        struct, (MessageType) type, visitFields(struct, type.asGroupType(), visitor));

  // 处理原始类型
  } else if (type.isPrimitive()) {
    org.apache.iceberg.types.Type.PrimitiveType iPrimitive =
        iType != null ? iType.asPrimitiveType() : null;
    return visitor.primitive(iPrimitive, type.asPrimitiveType());

  // 处理非原始类型，必须是组类型
  } else {
    GroupType group = type.asGroupType();
    LogicalTypeAnnotation annotation = group.getLogicalTypeAnnotation();
    // 处理列表逻辑类型
    if (annotation instanceof ListLogicalTypeAnnotation) {
      return visitList(iType, group, visitor);
    // 处理映射逻辑类型
    } else if (annotation instanceof MapLogicalTypeAnnotation) {
      return visitMap(iType, group, visitor);
    // 处理变体类型
    } else if (iType != null && iType.isVariantType()) {
      return visitVariant(iType.asVariantType(), group, visitor);
    }

    Types.StructType struct = iType != null ? iType.asStructType() : null;
    return visitor.struct(struct, group, visitFields(struct, group, visitor));
  }
}

  private static <T> T visitList(
      org.apache.iceberg.types.Type iType, GroupType group, TypeWithSchemaVisitor<T> visitor) {
    Preconditions.checkArgument(
        group.getFieldCount() == 1,
        "Invalid list: does not contain single repeated field: %s",
        group);

    Type repeatedElement = group.getFields().get(0);
    Preconditions.checkArgument(
        repeatedElement.isRepetition(Type.Repetition.REPEATED),
        "Invalid list: inner group is not repeated");

    Type listElement = ParquetSchemaUtil.determineListElementType(group);
    Types.ListType list = null;
    Types.NestedField element = null;
    if (iType != null) {
      list = iType.asListType();
      element = list.fields().get(0);
    }

    if (listElement.isRepetition(Type.Repetition.REPEATED)) {
      return visitTwoLevelList(list, element, group, listElement, visitor);
    } else {
      return visitThreeLevelList(list, element, group, listElement, visitor);
    }
  }

  private static <T> T visitMap(
      org.apache.iceberg.types.Type iType, GroupType group, TypeWithSchemaVisitor<T> visitor) {
    Preconditions.checkArgument(
        !group.isRepetition(Type.Repetition.REPEATED),
        "Invalid map: top-level group is repeated: %s",
        group);
    Preconditions.checkArgument(
        group.getFieldCount() == 1,
        "Invalid map: does not contain single repeated field: %s",
        group);

    GroupType repeatedKeyValue = group.getType(0).asGroupType();
    Preconditions.checkArgument(
        repeatedKeyValue.isRepetition(Type.Repetition.REPEATED),
        "Invalid map: inner group is not repeated");
    Preconditions.checkArgument(
        repeatedKeyValue.getFieldCount() <= 2,
        "Invalid map: repeated group does not have 2 fields");

    Types.MapType map = null;
    Types.NestedField keyField = null;
    Types.NestedField valueField = null;
    if (iType != null) {
      map = iType.asMapType();
      keyField = map.fields().get(0);
      valueField = map.fields().get(1);
    }

    visitor.fieldNames.push(repeatedKeyValue.getName());
    try {
      T keyResult = null;
      T valueResult = null;
      switch (repeatedKeyValue.getFieldCount()) {
        case 2:
          // if there are 2 fields, both key and value are projected
          keyResult = visitField(keyField, repeatedKeyValue.getType(0), visitor);
          valueResult = visitField(valueField, repeatedKeyValue.getType(1), visitor);
          break;
        case 1:
          // if there is just one, use the name to determine what it is
          Type keyOrValue = repeatedKeyValue.getType(0);
          if (keyOrValue.getName().equalsIgnoreCase("key")) {
            keyResult = visitField(keyField, keyOrValue, visitor);
            // value result remains null
          } else {
            valueResult = visitField(valueField, keyOrValue, visitor);
            // key result remains null
          }
          break;
        default:
          // both results will remain null
      }

      return visitor.map(map, group, keyResult, valueResult);

    } finally {
      visitor.fieldNames.pop();
    }
  }

  private static <T> T visitTwoLevelList(
      Types.ListType iListType,
      Types.NestedField iListElement,
      GroupType pListType,
      Type pListElement,
      TypeWithSchemaVisitor<T> visitor) {
    T elementResult = visitField(iListElement, pListElement, visitor);
    return visitor.list(iListType, pListType, elementResult);
  }

  private static <T> T visitThreeLevelList(
      Types.ListType iListType,
      Types.NestedField iListElement,
      GroupType pListType,
      Type pListElement,
      TypeWithSchemaVisitor<T> visitor) {
    visitor.fieldNames.push(pListType.getFieldName(0));

    try {
      T elementResult = visitField(iListElement, pListElement, visitor);

      return visitor.list(iListType, pListType, elementResult);
    } finally {
      visitor.fieldNames.pop();
    }
  }

  private static <T> T visitField(
      Types.NestedField iField, Type field, TypeWithSchemaVisitor<T> visitor) {
    visitor.fieldNames.push(field.getName());
    try {
      return visit(iField != null ? iField.type() : null, field, visitor);
    } finally {
      visitor.fieldNames.pop();
    }
  }

  private static <T> List<T> visitFields(
      Types.StructType struct, GroupType group, TypeWithSchemaVisitor<T> visitor) {
    List<T> results = Lists.newArrayListWithExpectedSize(group.getFieldCount());
    for (Type field : group.getFields()) {
      int id = -1;
      if (field.getId() != null) {
        id = field.getId().intValue();
      }
      Types.NestedField iField = (struct != null && id >= 0) ? struct.field(id) : null;
      results.add(visitField(iField, field, visitor));
    }

    return results;
  }

  private static <T> T visitVariant(
      Types.VariantType variant, GroupType variantGroup, TypeWithSchemaVisitor<T> visitor) {
    ParquetVariantVisitor<T> variantVisitor = visitor.variantVisitor();
    if (variantVisitor != null) {
      T variantResult = ParquetVariantVisitor.visit(variantGroup, variantVisitor);
      return visitor.variant(variant, variantGroup, variantResult);
    } else {
      return visitor.variant(variant, variantGroup, null);
    }
  }

  public T message(Types.StructType iStruct, MessageType message, List<T> fields) {
    return null;
  }

  public T struct(Types.StructType iStruct, GroupType struct, List<T> fields) {
    return null;
  }

  public T list(Types.ListType iList, GroupType array, T element) {
    return null;
  }

  public T map(Types.MapType iMap, GroupType map, T key, T value) {
    return null;
  }

  public T variant(Types.VariantType iVariant, GroupType variant, T result) {
    throw new UnsupportedOperationException("Not implemented for variant");
  }

  public T primitive(
      org.apache.iceberg.types.Type.PrimitiveType iPrimitive, PrimitiveType primitive) {
    return null;
  }

  public ParquetVariantVisitor<T> variantVisitor() {
    return null;
  }

  protected String[] currentPath() {
    return Lists.newArrayList(fieldNames.descendingIterator()).toArray(new String[0]);
  }

  protected String[] path(String name) {
    List<String> list = Lists.newArrayList(fieldNames.descendingIterator());
    list.add(name);
    return list.toArray(new String[0]);
  }
}
