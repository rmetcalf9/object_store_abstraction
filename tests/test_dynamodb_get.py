import unittest
from unittest.mock import Mock

from botocore.exceptions import ClientError

from object_store_abstraction.objectStores_DynamoDB import ConnectionContext


class TestDynamoDBGet(unittest.TestCase):
  def setUp(self):
    store = Mock()
    self.table = store.getTable.return_value
    self.connection = ConnectionContext(store)

  def test_missing_table_returns_same_result_as_missing_item(self):
    self.table.get_item.return_value = {}
    missing = self.connection.getObjectJSON("book", "123")
    self.assertEqual(missing, (None, None, None, None, None))

    self.table.get_item.side_effect = ClientError(
        {"Error": {"Code": "ResourceNotFoundException"}}, "GetItem"
    )
    self.assertEqual(self.connection.getObjectJSON("book", "123"), missing)

  def test_other_client_errors_propagate(self):
    error = ClientError({"Error": {"Code": "AccessDeniedException"}}, "GetItem")
    self.table.get_item.side_effect = error
    with self.assertRaises(ClientError) as raised:
      self.connection.getObjectJSON("book", "123")
    self.assertIs(raised.exception, error)
