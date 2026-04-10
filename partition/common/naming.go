package common

import "fmt"

func TopicName(serviceBundle, suffix string) string {
	return fmt.Sprintf("kapbit.%s.%s", serviceBundle, suffix)
}

func TransactionalID(prefix, serviceBundle string, partition int) string {
	return fmt.Sprintf("%s-%s-writer-%d", prefix, serviceBundle, partition)
}
