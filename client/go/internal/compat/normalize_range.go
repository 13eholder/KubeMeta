package compat

import "bytes"

func checkResourceRange(key, end []byte) error {
	if !bytes.HasSuffix(key, []byte("/")) && isPrefixRangeEnd(key, end) && len(key) > len("/registry/") && bytes.HasPrefix(key, []byte("/registry/")) && isResourceLayout(key[len("/registry/"):]) {
		return nil
	}

	resource, _ := splitResourceKey(key)
	if !isResourcePrefix(resource) {
		return invalidArgument("range cannot be normalized to a single resource range")
	}
	if isPrefixRangeEnd(resource, end) || bytes.HasPrefix(end, resource) {
		return nil
	}
	return invalidArgument("range cannot be normalized to a single resource range")
}

func isPrefixRangeEnd(prefix, end []byte) bool {
	for i := len(prefix) - 1; i >= 0; i-- {
		if prefix[i] != 0xff {
			return len(end) == i+1 && bytes.Equal(end[:i], prefix[:i]) && end[i] == prefix[i]+1
		}
	}
	return false
}

func isResourcePrefix(prefix []byte) bool {
	const root = "/registry/"
	return len(prefix) > len(root) && bytes.HasPrefix(prefix, []byte(root)) && bytes.HasSuffix(prefix, []byte("/")) && isResourceLayout(prefix[len(root):len(prefix)-1])
}

func isResourceLayout(path []byte) bool {
	firstEnd := bytes.IndexByte(path, '/')
	if firstEnd < 0 {
		return len(path) > 0 && !bytes.Contains(path, []byte("."))
	}
	first, second := path[:firstEnd], path[firstEnd+1:]
	return len(first) > 0 && bytes.Contains(first, []byte(".")) && len(second) > 0 && !bytes.Contains(second, []byte("/"))
}

func splitResourceKey(key []byte) (resource, suffix []byte) {
	if !bytes.HasPrefix(key, []byte("/registry")) {
		return nil, key
	}
	secondSlash := bytes.IndexByte(key[1:], '/')
	if secondSlash < 0 {
		return nil, key
	}
	segmentStart := secondSlash + 2
	thirdSlash := bytes.IndexByte(key[segmentStart:], '/')
	if thirdSlash < 0 {
		return key[:segmentStart], key[segmentStart:]
	}
	thirdSlash += segmentStart
	splitAt := thirdSlash + 1
	if bytes.Contains(key[segmentStart:thirdSlash], []byte(".")) {
		fourthSlash := bytes.IndexByte(key[splitAt:], '/')
		if fourthSlash >= 0 {
			splitAt += fourthSlash + 1
		}
	}
	return key[:splitAt], key[splitAt:]
}
