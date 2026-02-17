"""Product data source for the e-commerce recommendations feature store.

Defines:
    products_source  -- BatchSource for product catalog CSV
    ProductsSchema   -- Schema describing product columns
    products_st      -- SourceTable registering product data
"""

import features.entities as entities
import strata as st

# -- Source --

products_source = st.BatchSource(
    name="Product catalog",
    description="Product catalog with categories and pricing",
    config=st.DatabricksSourceConfig(
        catalog="ecommerce",
        schema_name="gold",
        table="dim_products",
    ),
    timestamp_field="created_at",
)


class ProductsSchema(st.Schema):
    product_id = st.Field(
        description="Product identifier", dtype="string", not_null=True
    )
    category = st.Field(
        description="Product category",
        dtype="string",
        allowed_values=["electronics", "clothing", "books", "home", "food"],
    )
    price = st.Field(description="Product price", dtype="float64", ge=0)
    brand = st.Field(description="Product brand", dtype="string")
    created_at = st.Field(description="Product creation date", dtype="datetime")


# -- Source table --

products_st = st.SourceTable(
    name="products",
    description="Product catalog data",
    source=products_source,
    entity=entities.product,
    timestamp_field="created_at",
    schema=ProductsSchema,
)
